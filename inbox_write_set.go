package noderunner

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// InboxWriteSet is the transaction-scoped write side of one processing
// slice. Node execution deliberately happens before this object is created:
// user code may take seconds or minutes and must not hold database row locks.
// The write-set itself is short: it confirms the already-held claim, writes
// downstream inbox rows, deletes the consumed row, then commits.
type InboxWriteSet interface {
	SaveInboxItem(item *DurableInboxItem) error
	ClaimInboxItem(workflowID string, seq int64, runnerID string, ttl time.Duration) (bool, error)
	ConfirmInboxClaim(workflowID string, seq int64, runnerID string, ttl time.Duration) (bool, error)
	DeleteInboxItem(workflowID string, seq int64) error
	Commit() error
	Rollback() error
}

// InboxWriteSetStore is the optional DurableInboxStore extension used by the
// engine to commit one slice's inbox writes atomically.
type InboxWriteSetStore interface {
	BeginInboxWriteSet(ctx context.Context) (InboxWriteSet, error)
}

type neatInboxWriteSet struct {
	store      *NeatInboxStore
	tx         *sql.Tx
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
	// deadlock: once BeginTx checkout out the only connection, a probe through
	// the pool would wait forever for a second connection.
	now, err := readDatabaseClock(s.sqlDB, s.clockProbe)
	if err != nil {
		unlockOnError()
		return nil, fmt.Errorf("failed to read database clock for inbox write-set: %w", err)
	}
	tx, err := s.sqlDB.BeginTx(ctx, nil)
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

// SaveInboxItem is the transaction-scoped form of NeatInboxStore.SaveInboxItem.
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
	enqueuedValue := any(enqueuedAt.UTC())
	if w.store.driver == "sqlite" || w.store.driver == "turso" {
		enqueuedValue = formatPortableSQLTime(enqueuedAt)
	}
	id, err := neatSQLInsertReturningID(
		w.tx,
		w.store.driver,
		inboxMessagesTable,
		[]string{"workflow_id", "node_id", "payload", "status", "enqueued_at"},
		[]any{item.WorkflowID, item.NodeID, raw, inboxRowPending, enqueuedValue},
		"seq",
	)
	if err != nil {
		return fmt.Errorf("failed to persist inbox message in write-set: %w", err)
	}
	item.Seq = id
	return nil
}

// ClaimInboxItem is the transaction-scoped compare-and-swap claim used for
// pipelined claims: while committing slice N, the backend may pre-claim the
// next queued row for the same runner. The transaction commits before that
// next row is executed, so user processing still never holds a database lock.
func (w *neatInboxWriteSet) ClaimInboxItem(workflowID string, seq int64, runnerID string, ttl time.Duration) (bool, error) {
	if err := w.ensureOpen(); err != nil {
		return false, err
	}
	now := w.now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	return claimInboxItemUsing(w.tx, w.store.driver, now, workflowID, seq, runnerID, ttl)
}

// ConfirmInboxClaim verifies that runnerID still owns the claimed row and
// renews the claim inside the write-set transaction. The renewal itself is
// almost always invisible because the ack delete follows in the same commit;
// its real purpose is the ownership-guarded row lock and the compare-and-swap
// proof that no rival claimant took the row while user code executed.
func (w *neatInboxWriteSet) ConfirmInboxClaim(workflowID string, seq int64, runnerID string, ttl time.Duration) (bool, error) {
	if err := w.ensureOpen(); err != nil {
		return false, err
	}
	if workflowID == "" || runnerID == "" || seq <= 0 {
		return false, fmt.Errorf("workflowID, runnerID and positive seq are required")
	}
	now := w.now
	if now.IsZero() {
		now = time.Now().UTC()
	}
	expires := formatPortableSQLTime(now.Add(ttl))
	claimedAt := formatPortableSQLTime(now)

	update := "UPDATE " + inboxMessagesTable + " SET status = ?, claimed_by = ?, claimed_at = ?, claim_expires_at = ? WHERE seq = ? AND workflow_id = ? AND status = ? AND claimed_by = ?"
	update = neatSQLRebind(w.store.driver, update)
	res, err := w.tx.Exec(update, inboxRowClaimed, runnerID, claimedAt, expires, seq, workflowID, inboxRowClaimed, runnerID)
	if err != nil {
		return false, fmt.Errorf("failed to confirm inbox message claim: %w", err)
	}
	if affected, err := res.RowsAffected(); err == nil && affected > 0 {
		return true, nil
	}

	// MySQL reports zero affected rows for a no-op owner renewal inside the
	// one-second stored timestamp resolution. Confirm the row state in the same
	// transaction rather than mistaking that no-op for a lost claim.
	selectStatement := "SELECT status, claimed_by FROM " + inboxMessagesTable + " WHERE seq = ? AND workflow_id = ?"
	selectStatement = neatSQLRebind(w.store.driver, selectStatement)
	var status, claimedBy sql.NullString
	err = w.tx.QueryRow(selectStatement, seq, workflowID).Scan(&status, &claimedBy)
	if isNeatNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("failed to read inbox message claim confirmation: %w", err)
	}
	return nullStringValue(status) == inboxRowClaimed && nullStringValue(claimedBy) == runnerID, nil
}

// DeleteInboxItem is the transaction-scoped delivery ack.
func (w *neatInboxWriteSet) DeleteInboxItem(workflowID string, seq int64) error {
	if err := w.ensureOpen(); err != nil {
		return err
	}
	statement := "DELETE FROM " + inboxMessagesTable + " WHERE seq = ? AND workflow_id = ?"
	statement = neatSQLRebind(w.store.driver, statement)
	if _, err := w.tx.Exec(statement, seq, workflowID); err != nil {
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
func (s *NeatInboxStore) ReleaseInboxClaim(workflowID string, seq int64, runnerID string) error {
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	statement := "UPDATE " + inboxMessagesTable + " SET status = ?, claimed_by = NULL, claimed_at = NULL, claim_expires_at = NULL WHERE seq = ? AND workflow_id = ? AND status = ? AND claimed_by = ?"
	statement = neatSQLRebind(s.driver, statement)
	if _, err := s.sqlDB.Exec(statement, inboxRowPending, seq, workflowID, inboxRowClaimed, runnerID); err != nil {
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
