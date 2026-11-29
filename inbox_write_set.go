package noderunner

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/dracory/neat/contracts/database/orm"
)

// InboxWriteSet is the transaction-scoped write side of one processing
// slice. Node execution deliberately happens before this object is created:
// user code may take seconds or minutes and must not hold database row locks.
// The write-set itself is short: it confirms the already-held claim, writes
// downstream inbox rows, deletes the consumed row, then commits.
type InboxWriteSet interface {
	SaveInboxItem(item *DurableInboxItem) error
	ClaimInboxItem(workflowID, id, runnerID string, ttl time.Duration) (bool, error)
	ConfirmInboxClaim(workflowID, id, runnerID string, ttl time.Duration) (bool, error)
	DeleteInboxItem(workflowID, id string) error
	// RecordJournalSlice writes the traveller-journal rows for this
	// slice (claim receipt, departed events, lineage edges, outcome)
	// inside the same transaction, so journal history shares the
	// write-set's atomicity. A journal failure aborts the slice the
	// same way an inbox write failure does.
	RecordJournalSlice(slice *JournalSlice) error
	Commit() error
	Rollback() error
}

// InboxWriteSetStore is the optional DurableInboxStore extension used by the
// engine to commit one slice's inbox writes atomically.
type InboxWriteSetStore interface {
	BeginInboxWriteSet(ctx context.Context) (InboxWriteSet, error)
}

// neatInboxWriteSet binds the write-set to neat's transaction-scoped query
// handle so downstream rows go through the same neat Create (UUIDv7
// pre-generation included) as autocommit saves. Raw statements that the
// compare-and-swap predicates still need run through the same handle's
// Exec/Raw+Scan, rebound to the dialect's placeholders first.
type neatInboxWriteSet struct {
	store      *NeatInboxStore
	tx         orm.Query
	now        time.Time
	done       bool
	serialized bool
}

// BeginInboxWriteSet starts a short transaction for the post-execution write
// side of one processing slice. The database clock probe intentionally remains
// outside the transaction; it is a read-only clock source, not part of the
// atomic write-set.
func (s *NeatInboxStore) BeginInboxWriteSet(ctx context.Context) (InboxWriteSet, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	serialized := s.lockSQLiteWrite()
	unlockOnError := func() {
		s.unlockSQLiteWrite(serialized)
	}
	// Probe before opening the transaction. Besides keeping the read-only clock
	// probe outside the write-set, this avoids a single-connection SQLite pool
	// deadlock: once the transaction checks out the only connection, a probe
	// through the pool would wait forever for a second connection.
	now, err := readDatabaseClock(s.sqlDB, s.clockProbe)
	if err != nil {
		unlockOnError()
		return nil, fmt.Errorf("failed to read database clock for inbox write-set: %w", err)
	}
	tx, err := s.db.Query().Begin()
	if err != nil {
		unlockOnError()
		return nil, fmt.Errorf("begin inbox write-set transaction: %w", err)
	}
	return &neatInboxWriteSet{store: s, tx: tx, now: now, serialized: serialized}, nil
}

func (w *neatInboxWriteSet) closeSerialized() {
	if w.serialized && w.store != nil {
		w.serialized = false
		w.store.writeSetMu.Unlock()
	}
}

func (w *neatInboxWriteSet) ensureOpen() error {
	if w == nil || w.tx == nil || w.done {
		return fmt.Errorf("inbox write-set is closed")
	}
	return nil
}

// SaveInboxItem is the transaction-scoped form of NeatInboxStore.SaveInboxItem:
// neat's Create pre-generates the UUIDv7 id inside the transaction, and the
// database-assigned sequence is read back on the same handle.
func (w *neatInboxWriteSet) SaveInboxItem(item *DurableInboxItem) error {
	if err := w.ensureOpen(); err != nil {
		return err
	}
	raw, err := marshalInboxPayload(item.Payload)
	if err != nil {
		return fmt.Errorf("failed to serialize inbox payload: %w", err)
	}
	enqueuedAt := item.EnqueuedAt
	if enqueuedAt.IsZero() {
		enqueuedAt = time.Now()
	}
	row := newInboxRow(item, raw, enqueuedAt)
	if err := w.tx.Model(&neatInboxRow{}).Omit("sequence").Create(row); err != nil {
		return fmt.Errorf("failed to persist inbox message in write-set: %w", err)
	}
	item.ID = row.ID
	sequence, err := w.store.inboxSequenceByID(w.tx, row.ID)
	if err != nil {
		return fmt.Errorf("failed to read assigned inbox sequence in write-set: %w", err)
	}
	item.Sequence = sequence
	// Journal the hop arrival inside the same transaction: a journal
	// write failure aborts the slice exactly like an inbox failure.
	if jw := w.store.journalWriterFor(w.tx); jw != nil {
		if err := jw.journalArrive(item, enqueuedAt); err != nil {
			return fmt.Errorf("failed to journal inbox arrival in write-set: %w", err)
		}
	}
	return nil
}

// RecordJournalSlice implements the journal half of the slice commit.
func (w *neatInboxWriteSet) RecordJournalSlice(slice *JournalSlice) error {
	if err := w.ensureOpen(); err != nil {
		return err
	}
	jw := w.store.journalWriterFor(w.tx)
	if jw == nil || slice == nil {
		return nil
	}
	return jw.recordSlice(slice)
}

// ClaimInboxItem is the transaction-scoped compare-and-swap claim used for
// pipelined claims: while committing slice N, the backend may pre-claim the
// next queued row for the same runner. The transaction commits before that
// next row is executed, so user processing still never holds a database lock.
func (w *neatInboxWriteSet) ClaimInboxItem(workflowID, id, runnerID string, ttl time.Duration) (bool, error) {
	if err := w.ensureOpen(); err != nil {
		return false, err
	}
	now := w.now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return claimInboxItemUsing(w.tx, w.store.driver, now, workflowID, id, runnerID, ttl)
}

// ConfirmInboxClaim verifies that runnerID still owns the claimed row and
// renews the claim inside the write-set transaction. The renewal itself is
// almost always invisible because the ack delete follows in the same commit;
// its real purpose is the ownership-guarded row lock and the compare-and-swap
// proof that no rival claimant took the row while user code executed.
func (w *neatInboxWriteSet) ConfirmInboxClaim(workflowID, id, runnerID string, ttl time.Duration) (bool, error) {
	if err := w.ensureOpen(); err != nil {
		return false, err
	}
	if workflowID == "" || runnerID == "" || id == "" {
		return false, fmt.Errorf("workflowID, runnerID and id are required")
	}
	now := w.now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	expires := formatPortableSQLTime(now.Add(ttl))
	claimedAt := formatPortableSQLTime(now)

	update := "UPDATE " + inboxMessagesTable + " SET status = ?, claimed_by = ?, claimed_at = ?, claim_expires_at = ? WHERE id = ? AND workflow_id = ? AND status = ? AND claimed_by = ?"
	update = neatSQLRebind(w.store.driver, update)
	res, err := w.tx.Exec(update, inboxRowClaimed, runnerID, claimedAt, expires, id, workflowID, inboxRowClaimed, runnerID)
	if err != nil {
		return false, fmt.Errorf("failed to confirm inbox message claim: %w", err)
	}
	if res.RowsAffected > 0 {
		return true, nil
	}

	// MySQL reports zero affected rows for a no-op owner renewal inside the
	// one-second stored timestamp resolution. Confirm the row state in the same
	// transaction rather than mistaking that no-op for a lost claim.
	selectStatement := "SELECT status, claimed_by FROM " + inboxMessagesTable + " WHERE id = ? AND workflow_id = ?"
	selectStatement = neatSQLRebind(w.store.driver, selectStatement)
	var scanned any
	err = w.tx.Raw(selectStatement, id, workflowID).Scan(&scanned)
	if isNeatNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("failed to read inbox message claim confirmation: %w", err)
	}
	row, ok := scanned.(map[string]any)
	if !ok {
		return false, fmt.Errorf("unexpected claim-confirmation scan shape %T", scanned)
	}
	return scanStringValue(row["status"]) == inboxRowClaimed && scanStringValue(row["claimed_by"]) == runnerID, nil
}

// DeleteInboxItem is the transaction-scoped delivery ack.
func (w *neatInboxWriteSet) DeleteInboxItem(workflowID, id string) error {
	if err := w.ensureOpen(); err != nil {
		return err
	}
	statement := "DELETE FROM " + inboxMessagesTable + " WHERE id = ? AND workflow_id = ?"
	statement = neatSQLRebind(w.store.driver, statement)
	if _, err := w.tx.Exec(statement, id, workflowID); err != nil {
		return fmt.Errorf("failed to delete inbox message in write-set: %w", err)
	}
	return nil
}

func (w *neatInboxWriteSet) Commit() error {
	if err := w.ensureOpen(); err != nil {
		return err
	}
	w.done = true
	defer w.closeSerialized()
	if err := w.tx.Commit(); err != nil {
		return fmt.Errorf("commit inbox write-set: %w", err)
	}
	return nil
}

func (w *neatInboxWriteSet) Rollback() error {
	if w == nil || w.tx == nil || w.done {
		return nil
	}
	w.done = true
	defer w.closeSerialized()
	if err := w.tx.Rollback(); err != nil {
		return fmt.Errorf("rollback inbox write-set: %w", err)
	}
	return nil
}

// ReleaseInboxClaim is a best-effort compensation used after a write-set is
// rolled back locally. It reopens only a row still owned by runnerID, so a
// statement failure does not strand the message behind the full claim TTL.
// It is never a substitute for crash recovery: a process crash cannot run
// compensation, and the lease expiry remains the correctness mechanism.
func (s *NeatInboxStore) ReleaseInboxClaim(workflowID, id, runnerID string) error {
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	statement := "UPDATE " + inboxMessagesTable + " SET status = ?, claimed_by = NULL, claimed_at = NULL, claim_expires_at = NULL WHERE id = ? AND workflow_id = ? AND status = ? AND claimed_by = ?"
	statement = neatSQLRebind(s.driver, statement)
	if _, err := s.db.Query().Exec(statement, inboxRowPending, id, workflowID, inboxRowClaimed, runnerID); err != nil {
		return fmt.Errorf("failed to release inbox message claim: %w", err)
	}
	return nil
}

// neatSQLRebind converts question-mark placeholders to the positional form
// used by PostgreSQL. The statements rebound here contain no literal question
// marks, so a byte-wise rewrite is sufficient and keeps the SQL construction
// dialect-independent at the call sites.
func neatSQLRebind(driver, query string) string {
	if driver != "postgres" {
		return query
	}
	var out strings.Builder
	out.Grow(len(query) + 8)
	index := 1
	for _, r := range query {
		if r == '?' {
			out.WriteString(fmt.Sprintf("$%d", index))
			index++
			continue
		}
		out.WriteRune(r)
	}
	return out.String()
}

var _ InboxWriteSetStore = (*NeatInboxStore)(nil)
