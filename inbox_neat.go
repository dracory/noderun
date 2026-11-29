package noderunner

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/dracory/neat"
	neatschema "github.com/dracory/neat/contracts/database/schema"

	"github.com/dracory/nodestore"
)

// This file implements the production DurableInboxStore for the
// nodestore-backed engine (task always_persisted_messages):
// every message handoff between nodes leaves a row in the shared
// node_inbox_messages table BEFORE the downstream node may process it.
// Multiple runners sharing one DSN (SQLite file, Postgres, MySQL) all
// see the same rows; the workflow lease decides which runner drains.
//
// Lifecycle per row: pending -> claimed -> deleted.
//   - SaveInboxItem inserts status='pending' — the hop record.
//   - ClaimInboxItem is the atomic conditional UPDATE a draining runner
//     performs at dequeue time; the claim is a lease with TTL
//     (claim_expires_at), never a bare delete, so a dead claimant's
//     rows become claimable again — at-least-once delivery, msgId is
//     the dedup key downstream.
//   - DeleteInboxItem is the ack, issued after the item was dispatched
//     to the node and its downstream offers were persisted. A row left
//     'claimed' means "picked up but crashed mid-process" and is
//     requeued on the next drain, distinct from never-touched 'pending'.
//
// Ordering: seq is the auto-increment id assigned at persist time, so
// concurrent emit calls cannot reorder rows; loads order by seq and the
// drain is per-node FIFO.
//
// Portability: claim expiry is stored as fixed-width UTC text and expiry
// decisions are made in Go against the database clock probed through the
// driver. SQL datetime types and CURRENT_TIMESTAMP representations differ
// across SQLite, PostgreSQL and MySQL; the SQL claims themselves use portable
// equality predicates over the exact row state read before the update. The
// table is separate from flowadmin's inbox_messages
// because the serialized payload envelope differs (flowrunner.Message vs
// nodestore.MessageInterface); sharing it would let the two engines corrupt
// each other's rows.

// inboxMessagesTable is the durable handoff table name.
const inboxMessagesTable = "node_inbox_messages"

// inboxRowStatus* enumerate the row lifecycle.
const (
	inboxRowPending = "pending"
	inboxRowClaimed = "claimed"
)

// neatInboxRow is the database row for node_inbox_messages. The
// auto-increment seq defines dequeue order per workflow.
type neatInboxRow struct {
	Seq            int64     `db:"seq"`
	WorkflowID     string    `db:"workflow_id"`
	NodeID         string    `db:"node_id"`
	Payload        string    `db:"payload"`
	Status         string    `db:"status"`
	ClaimedBy      string    `db:"claimed_by"`
	ClaimedAt      string    `db:"claimed_at"`
	ClaimExpiresAt string    `db:"claim_expires_at"`
	EnqueuedAt     time.Time `db:"enqueued_at"`
}

// TableName specifies the table name
func (neatInboxRow) TableName() string {
	return inboxMessagesTable
}

// inboxPayload is the serialized form of a queued message envelope:
// enough of nodestore.MessageInterface to rebuild it with lineage
// (msgId, parentMsgId via Metadata) and error state intact. Payload and
// metadata use the shared durable payload JSON codec so []byte values
// keep their binary type across the database round-trip.
type inboxPayload struct {
	ID        string          `json:"id,omitempty"`
	Payload   json.RawMessage `json:"payload,omitempty"`
	Metadata  json.RawMessage `json:"metadata,omitempty"`
	Error     *string         `json:"error,omitempty"`
	CreatedAt time.Time       `json:"created_at,omitempty"`
}

func marshalInboxPayload(msg nodestore.MessageInterface) (string, error) {
	p := inboxPayload{}
	if msg != nil {
		p.ID = msg.GetID()
		if msg.GetPayload() != nil {
			payload, err := nodestore.MarshalPayloadJSON(msg.GetPayload())
			if err != nil {
				return "", err
			}
			p.Payload = json.RawMessage(payload)
		}
		if len(msg.GetMetadata()) > 0 {
			metadata, err := nodestore.MarshalPayloadJSON(msg.GetMetadata())
			if err != nil {
				return "", err
			}
			p.Metadata = json.RawMessage(metadata)
		}
		p.Error = msg.GetError()
		p.CreatedAt = msg.GetCreatedAt()
	}
	raw, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	return string(raw), nil
}

func unmarshalInboxPayload(raw string) (nodestore.MessageInterface, error) {
	var p inboxPayload
	if err := json.Unmarshal([]byte(raw), &p); err != nil {
		return nil, err
	}
	var payload any
	if len(p.Payload) > 0 {
		decoded, err := nodestore.UnmarshalPayloadJSON(p.Payload)
		if err != nil {
			return nil, err
		}
		payload = decoded
	}
	metadata := map[string]interface{}{}
	if len(p.Metadata) > 0 {
		decoded, err := nodestore.UnmarshalPayloadJSON(p.Metadata)
		if err != nil {
			return nil, err
		}
		metadataMap, ok := decoded.(map[string]interface{})
		if !ok {
			return nil, fmt.Errorf("inbox metadata is not a JSON object")
		}
		metadata = metadataMap
	}
	msg := nodestore.NewMessage().SetID(p.ID).SetPayload(payload).SetMetadata(metadata)
	if p.Error != nil {
		msg.SetError(*p.Error)
	}
	if !p.CreatedAt.IsZero() {
		msg.SetCreatedAt(p.CreatedAt)
	}
	return msg, nil
}

// NeatInboxStore is the neat-backed DurableInboxStore. Construct it on
// the same *sql.DB the entitystore uses (see nodeadmin) so workflows
// and their queued messages share one database — that sharing is what
// makes handoff visible to every runner.
type NeatInboxStore struct {
	db         *neat.Database
	sqlDB      *sql.DB
	driver     string
	clockProbe databaseClockProbe
	// SQLite permits only one database writer at a time. Slice write-sets are
	// short, but under a multi-runner drain even a small transaction is long
	// enough to create a lock convoy when several goroutines share this store.
	// The mutex serializes this store's SQLite writes (autocommit writes and
	// the post-execution write transaction); node execution and independent
	// reads remain concurrent. Client-server databases already provide
	// concurrency control and do not use it.
	writeSetMu sync.Mutex
}

func (s *NeatInboxStore) lockSQLiteWrite() bool {
	if s.driver == "sqlite" || s.driver == "turso" {
		s.writeSetMu.Lock()
		return true
	}
	return false
}

func (s *NeatInboxStore) unlockSQLiteWrite(locked bool) {
	if locked {
		s.writeSetMu.Unlock()
	}
}

// NewNeatInboxStore wraps an open *sql.DB in a neat Database (driver
// auto-detected) and migrates the node_inbox_messages table. The caller
// keeps ownership of sqlDB — Close only releases neat's bookkeeping.
func NewNeatInboxStore(sqlDB *sql.DB) (*NeatInboxStore, error) {
	if sqlDB == nil {
		return nil, fmt.Errorf("neat inbox store: sqlDB is nil")
	}
	db, err := neat.NewFromSQLDB(sqlDB)
	if err != nil {
		return nil, fmt.Errorf("neat inbox store: %w", err)
	}
	s := &NeatInboxStore{
		db:     db,
		sqlDB:  sqlDB,
		driver: db.Query().Driver().String(),
	}
	if err := s.migrate(); err != nil {
		return nil, fmt.Errorf("neat inbox store migrate: %w", err)
	}
	return s, nil
}

// migrate creates node_inbox_messages on first use and adds the claim
// columns to tables created before they existed.
func (s *NeatInboxStore) migrate() error {
	schema := s.db.Schema()
	if !schema.HasTable(inboxMessagesTable) {
		err := schema.Create(inboxMessagesTable, func(t neatschema.Blueprint) {
			t.ID("seq")
			t.String("workflow_id")
			t.String("node_id")
			t.Text("payload")
			t.String("status")
			t.String("claimed_by").Nullable()
			// Claim timestamps are TEXT columns storing the
			// 'YYYY-MM-DD HH:MM:SS' UTC layout. String-typed columns
			// pass the value through verbatim (datetime columns would
			// rebind it), and expiry comparisons are performed in Go
			// against the probed database clock rather than as
			// database-specific datetime arithmetic.
			t.String("claimed_at").Nullable()
			t.String("claim_expires_at").Nullable()
			t.DateTime("enqueued_at").Nullable()
			t.Index("workflow_id")
		})
		if err != nil {
			return err
		}
	}
	// Upgrade path: tables created by an earlier build without the
	// claim columns gain them here (all string-typed; see above).
	for _, col := range []string{"status", "claimed_by", "claimed_at", "claim_expires_at"} {
		if schema.HasColumn(inboxMessagesTable, col) {
			continue
		}
		err := schema.Table(inboxMessagesTable, func(t neatschema.Blueprint) {
			t.String(col).Nullable()
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// neatInboxClaimState is the exact nullable claim state read before a
// compare-and-swap claim update. Nullability is preserved here so the update
// predicate can distinguish NULL from an empty string.
type neatInboxClaimState struct {
	Seq            int64          `db:"seq"`
	WorkflowID     string         `db:"workflow_id"`
	Status         sql.NullString `db:"status"`
	ClaimedBy      sql.NullString `db:"claimed_by"`
	ClaimedAt      sql.NullString `db:"claimed_at"`
	ClaimExpiresAt sql.NullString `db:"claim_expires_at"`
}

func (neatInboxClaimState) TableName() string {
	return inboxMessagesTable
}

func nullStringValue(value sql.NullString) string {
	if !value.Valid {
		return ""
	}
	return value.String
}

// inboxClaimPrefilter bounds the drain scan to rows that can ever satisfy
// inboxClaimable for store-written timestamp values. The probed database-clock
// value is bound as text; it is never compared with a SQL datetime keyword.
// The Go check below remains the authoritative expiry decision.
const inboxClaimPrefilter = "(status = '" + inboxRowPending + "' OR status IS NULL OR claim_expires_at < ? OR claimed_by = ?)"

// inboxClaimable is the portable form of the old SQL predicate: never
// claimed, expired, or already owned by runnerID. The expiry decision uses
// the database clock in Go because the compared columns are text and SQL
// datetime representations are dialect-specific.
func inboxClaimable(status, claimedBy, claimExpiresAt, runnerID string, now time.Time) bool {
	if status == inboxRowPending || status == "" {
		return true
	}
	if runnerID != "" && claimedBy == runnerID {
		return true
	}
	return portableSQLTimeExpired(claimExpiresAt, now)
}

func inboxRowClaimable(row neatInboxRow, runnerID string, now time.Time) bool {
	return inboxClaimable(row.Status, row.ClaimedBy, row.ClaimExpiresAt, runnerID, now)
}

func appendNullableStringPredicate(where string, args []any, column string, value sql.NullString) (string, []any) {
	if value.Valid {
		return where + " AND " + column + " = ?", append(args, value.String)
	}
	return where + " AND " + column + " IS NULL", args
}

// readInboxClaimState reads through database/sql so sql.NullString preserves
// the difference between NULL and empty values exactly. That nullability is
// part of the compare-and-swap predicate used by ClaimInboxItem.
func (s *NeatInboxStore) readInboxClaimState(workflowID string, seq int64) (neatInboxClaimState, error) {
	return readInboxClaimStateUsing(s.sqlDB, s.driver, workflowID, seq)
}

func readInboxClaimStateUsing(q neatSQLQueryable, driver, workflowID string, seq int64) (neatInboxClaimState, error) {
	var state neatInboxClaimState
	selectStatement := "SELECT seq, workflow_id, status, claimed_by, claimed_at, claim_expires_at FROM " + inboxMessagesTable +
		" WHERE seq = " + neatSQLPlaceholder(driver, 1) +
		" AND workflow_id = " + neatSQLPlaceholder(driver, 2)
	err := q.QueryRow(selectStatement, seq, workflowID).Scan(
		&state.Seq,
		&state.WorkflowID,
		&state.Status,
		&state.ClaimedBy,
		&state.ClaimedAt,
		&state.ClaimExpiresAt,
	)
	return state, err
}

// inboxClaimAlreadyHeld reports whether the row is already claimed by
// runnerID with an expiry at least as late as desiredExpires. It is used to
// interpret MySQL's zero-rows-affected result for a no-op owner re-claim.
func inboxClaimAlreadyHeld(state neatInboxClaimState, runnerID, desiredExpires string) bool {
	if nullStringValue(state.Status) != inboxRowClaimed || nullStringValue(state.ClaimedBy) != runnerID {
		return false
	}
	actualExpires := nullStringValue(state.ClaimExpiresAt)
	if actualExpires == "" {
		return false
	}
	if actualExpires == desiredExpires {
		return true
	}
	actual, actualOK := parsePortableSQLTime(actualExpires)
	desired, desiredOK := parsePortableSQLTime(desiredExpires)
	return actualOK && desiredOK && !actual.Before(desired)
}

// loadInbox is the shared query behind LoadInbox / LoadInboxFor. One clock
// probe serves the whole drain batch: it bounds the SQL scan and is then
// reused for every authoritative Go expiry check in that batch.
func (s *NeatInboxStore) loadInbox(workflowID, runnerID string) ([]DurableInboxItem, error) {
	now, err := readDatabaseClock(s.sqlDB, s.clockProbe)
	if err != nil {
		return nil, fmt.Errorf("failed to read database clock for inbox load: %w", err)
	}
	var rows []neatInboxRow
	q := s.db.Query().Model(&neatInboxRow{}).
		Where("workflow_id = ? AND "+inboxClaimPrefilter, workflowID, formatPortableSQLProbeTime(now), runnerID).
		OrderBy("seq")
	if err := q.Find(&rows); err != nil {
		return nil, fmt.Errorf("failed to load inbox: %w", err)
	}
	items := make([]DurableInboxItem, 0, len(rows))
	for _, row := range rows {
		if !inboxRowClaimable(row, runnerID, now) {
			continue
		}
		payload, err := unmarshalInboxPayload(row.Payload)
		if err != nil {
			// A corrupt row must not wedge the queue — drop it, but
			// surface the loss instead of deleting silently.
			log.Printf("warning: dropping corrupt durable inbox row seq=%d for workflow %s: %v", row.Seq, workflowID, err)
			_ = s.DeleteInboxItem(workflowID, row.Seq)
			continue
		}
		items = append(items, DurableInboxItem{
			WorkflowID: row.WorkflowID,
			NodeID:     row.NodeID,
			Seq:        row.Seq,
			Payload:    payload,
			EnqueuedAt: row.EnqueuedAt,
		})
	}
	return items, nil
}

// LoadInbox implements DurableInboxStore: surviving pending rows and
// expired claims for the workflow in seq order. A live claim held by
// another runner is excluded — that runner owns the row.
func (s *NeatInboxStore) LoadInbox(workflowID string) ([]DurableInboxItem, error) {
	return s.loadInbox(workflowID, "")
}

// LoadInboxFor implements workflowClaimLoader: additionally returns
// rows already claimed by runnerID, so a restarting runner requeues its
// own mid-process crash leftovers immediately instead of waiting out
// the claim TTL.
func (s *NeatInboxStore) LoadInboxFor(workflowID, runnerID string) ([]DurableInboxItem, error) {
	return s.loadInbox(workflowID, runnerID)
}

// SaveInboxItem implements DurableInboxStore: serializes the envelope
// and inserts a 'pending' row; item.Seq is assigned from the
// auto-increment id — that IS the seq-at-persist ordering key.
func (s *NeatInboxStore) SaveInboxItem(item *DurableInboxItem) error {
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	raw, err := marshalInboxPayload(item.Payload)
	if err != nil {
		return fmt.Errorf("failed to serialize inbox payload: %w", err)
	}
	enqueuedAt := item.EnqueuedAt
	if enqueuedAt.IsZero() {
		enqueuedAt = time.Now()
	}
	// The table's identity column is seq, not id. Insert through database/sql
	// so PostgreSQL can return that real column explicitly; neat's generic
	// InsertGetId hard-codes RETURNING id on PostgreSQL. Match neat's time
	// binding contract as well: SQLite stores UTC datetime text while the
	// client-server drivers receive a UTC time value.
	enqueuedValue := any(enqueuedAt.UTC())
	if s.driver == "sqlite" || s.driver == "turso" {
		enqueuedValue = formatPortableSQLTime(enqueuedAt)
	}
	id, err := neatSQLInsertReturningID(
		s.sqlDB,
		s.driver,
		inboxMessagesTable,
		[]string{"workflow_id", "node_id", "payload", "status", "enqueued_at"},
		[]any{item.WorkflowID, item.NodeID, raw, inboxRowPending, enqueuedValue},
		"seq",
	)
	if err != nil {
		return fmt.Errorf("failed to persist inbox message: %w", err)
	}
	item.Seq = id
	return nil
}

// execInboxClaimUpdate issues the compare-and-swap claim UPDATE against
// either the pooled database handle or a transaction. The predicate preserves
// the exact nullable state read before the update, so a concurrent claimant
// makes the update affect zero rows instead of overwriting the winner.
func execInboxClaimUpdate(q neatSQLQueryable, driver, workflowID string, seq int64, runnerID, claimedAt, expires string, state neatInboxClaimState) (sql.Result, error) {
	where := "seq = ? AND workflow_id = ?"
	args := []any{seq, workflowID}
	where, args = appendNullableStringPredicate(where, args, "status", state.Status)
	where, args = appendNullableStringPredicate(where, args, "claimed_by", state.ClaimedBy)
	where, args = appendNullableStringPredicate(where, args, "claimed_at", state.ClaimedAt)
	where, args = appendNullableStringPredicate(where, args, "claim_expires_at", state.ClaimExpiresAt)

	statement := "UPDATE " + inboxMessagesTable +
		" SET status = ?, claimed_by = ?, claimed_at = ?, claim_expires_at = ? WHERE " + where
	statement = neatSQLRebind(driver, statement)
	args = append([]any{inboxRowClaimed, runnerID, claimedAt, expires}, args...)
	return q.Exec(statement, args...)
}

// claimInboxItemUsing is the shared compare-and-swap claim implementation.
// It runs on *sql.DB for lease acquisition at dequeue time and on *sql.Tx
// when the previous slice pre-claims the next row inside its short write-set
// commit. The clock value is supplied by the caller so transaction-scoped
// claims never probe through a potentially single-connection pool while the
// transaction holds that connection.
func claimInboxItemUsing(q neatSQLQueryable, driver string, now time.Time, workflowID string, seq int64, runnerID string, ttl time.Duration) (bool, error) {
	expires := formatPortableSQLTime(now.Add(ttl))
	claimedAt := formatPortableSQLTime(now)

	state, err := readInboxClaimStateUsing(q, driver, workflowID, seq)
	if isNeatNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("failed to read inbox message claim state: %w", err)
	}
	if !inboxClaimable(nullStringValue(state.Status), nullStringValue(state.ClaimedBy), nullStringValue(state.ClaimExpiresAt), runnerID, now) {
		return false, nil
	}

	res, err := execInboxClaimUpdate(q, driver, workflowID, seq, runnerID, claimedAt, expires, state)
	if err != nil {
		return false, fmt.Errorf("failed to claim inbox message: %w", err)
	}
	if affected, affectedErr := res.RowsAffected(); affectedErr == nil && affected > 0 {
		return true, nil
	}
	if driver != "mysql" {
		return false, nil
	}

	// MySQL reports zero affected rows when the update writes exactly the
	// same values. That happens for an owner re-claim inside the stored
	// one-second timestamp resolution, so confirm the resulting ownership
	// instead of mistaking the no-op write for a lost race.
	state, err = readInboxClaimStateUsing(q, driver, workflowID, seq)
	if isNeatNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("failed to confirm inbox message claim: %w", err)
	}
	return inboxClaimAlreadyHeld(state, runnerID, expires), nil
}

// ClaimInboxItem implements InboxClaimer. It first probes the database clock
// and reads the row's exact nullable claim state, decides expiry in Go, then
// issues one atomic compare-and-swap UPDATE constrained to that exact state.
// A concurrent claimant changes at least one constrained field, so the losing update
// affects zero rows and never double-delivers.
func (s *NeatInboxStore) ClaimInboxItem(workflowID string, seq int64, runnerID string, ttl time.Duration) (bool, error) {
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	now, err := readDatabaseClock(s.sqlDB, s.clockProbe)
	if err != nil {
		return false, fmt.Errorf("failed to read database clock for inbox claim: %w", err)
	}
	return claimInboxItemUsing(s.sqlDB, s.driver, now, workflowID, seq, runnerID, ttl)
}

// DeleteInboxItem implements DurableInboxStore (the delivery ack).
func (s *NeatInboxStore) DeleteInboxItem(workflowID string, seq int64) error {
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	if _, err := s.db.Query().Model(&neatInboxRow{}).
		Where("workflow_id = ?", workflowID).
		Where("seq = ?", seq).
		Delete(); err != nil {
		return fmt.Errorf("failed to delete inbox message: %w", err)
	}
	return nil
}

// DeleteWorkflowInbox implements DurableInboxStore: drops every queued
// row for the workflow.
func (s *NeatInboxStore) DeleteWorkflowInbox(workflowID string) error {
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	if _, err := s.db.Query().Model(&neatInboxRow{}).
		Where("workflow_id = ?", workflowID).
		Delete(); err != nil {
		return fmt.Errorf("failed to delete workflow inbox: %w", err)
	}
	return nil
}

// Compile-time checks: the store satisfies the durable contract plus
// the claim and runner-aware load extensions the engine probes for.
var _ DurableInboxStore = (*NeatInboxStore)(nil)
var _ InboxClaimer = (*NeatInboxStore)(nil)
var _ workflowClaimLoader = (*NeatInboxStore)(nil)
