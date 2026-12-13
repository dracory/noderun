package noderunner

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"
)

// This file implements the durable inbox backend (decision
// bounded_inbox_durable_queue, extended by task
// always_persisted_messages): a write-through persistence
// layer behind InboxBackend so queued messages survive a process crash
// or restart — "the queue is a place, not a pipe".
//
// Durability is now the DEFAULT whenever a DurableInboxStore is
// configured (GOD ruling 2026-11-24: multiple runners may share one DB,
// so every hop must leave a durable record). The per-node opt-in keys —
// node.Data["inboxDurable"], workflow.View["inboxDurable"],
// WorkflowEngine.InboxDurable — are SUPERSEDED and no longer consulted;
// they remain parseable only for config compatibility. An engine with
// no store keeps pure-memory inboxes (standalone dev without a DB).
//
// Semantics:
//   - Enqueue writes a 'pending' row BEFORE the item becomes visible to
//     the traversal; a persist failure fails the offer (reported as an
//     inbox error event) rather than silently degrading to memory.
//   - Ordering is preserved by the store's monotonically increasing
//     sequence column, assigned at persist time; LoadInbox returns
//     rows in sequence order.
//   - Items parked on the block-policy waitlist are not yet persisted
//     (they were never admitted); capacity bounds that loss.
//   - The in-memory entry list is a traversal-time cache; the DB row is
//     the store of record.
//
// Claim lifecycle (stores implementing InboxClaimer, e.g.
// NeatInboxStore): Dequeue transitions the row pending -> claimed via
// an atomic conditional UPDATE (claimed_by = runner id, claim_expires_at
// = now + claim TTL), and Ack(id) deletes it only AFTER the item was
// dispatched to the node and its downstream offers persisted. A crash
// between claim and ack leaves a 'claimed' row — distinguishable from
// never-picked-up 'pending' — which becomes claimable again after
// expiry (claim is a lease, never a bare delete; at-least-once, msgId
// is the dedup key). Stores without claim support keep the legacy
// delete-on-dequeue behaviour (the single in-flight item may be lost or
// delivered twice).
//
// Restart / cross-runner:
//   - On every workflow start the engine re-queues surviving rows for
//     that workflow in sequence order (see requeueDurable in engine.go).
//   - Multi-runner: runners sharing one DSN share the
//     node_inbox_messages table. nodestore.WorkflowInterface leases
//     (engine_lease.go) guarantee at most one runner executes a
//     workflow; the workflow lease is the coarse lock and the claim
//     columns are the fine-grained receipt. When a runner dies its
//     lease expires; the runner that next starts the workflow claims
//     the lease and re-queues the dead runner's pending + expired
//     rows — the lease handoff IS the queue handoff.
//   - The synchronous httpTrigger -> httpResponse path is out of
//     scope: the client socket dies with the process, so a persisted
//     response buys nothing.

// DurableInboxItem is one persisted inbox row. ID is the row's identity —
// a UUIDv7 string — assigned by the store on save and used by every
// claim, ack and lookup. Sequence is the enqueue ordering value
// (seq_ms under entitystore): LoadInbox returns items in sequence
// order, which defines global dequeue order. The type itself is
// aliased to nodestore.RunInboxItem in durable_aliases.go.

// DurableInboxStore is the persistence contract behind the durable
// inbox backend. It lives in flowrunner (like LeaseStore) because the
// import direction is flowadmin/storage -> flowrunner.
// Implementations must return rows ordered by Sequence.
type DurableInboxStore interface {
	// LoadInbox returns all surviving queued items for a workflow in
	// sequence order.
	LoadInbox(workflowID string) ([]DurableInboxItem, error)
	// SaveInboxItem persists item and fills in its ID and Sequence.
	SaveInboxItem(item *DurableInboxItem) error
	// DeleteInboxItem removes one persisted row (delivery ack).
	DeleteInboxItem(workflowID, id string) error
	// DeleteWorkflowInbox drops every queued row for a workflow
	// (called when the workflow itself is deleted).
	DeleteWorkflowInbox(workflowID string) error
}

// storedItemAdmitter is the optional backend contract used by the
// restart requeue: it admits an already-persisted item together with
// its row id, so dequeue acks the ORIGINAL row instead of inserting
// a duplicate.
type storedItemAdmitter interface {
	AdmitStored(item InboxItem, id string)
}

// InboxClaimer is the optional DurableInboxStore extension for the
// pending -> claimed -> deleted lifecycle. ClaimInboxItem performs one
// atomic conditional UPDATE: it succeeds only when the row is pending,
// its previous claim expired, or runnerID already holds it. claimed=false
// means a live claim by another runner — the drainer must skip the row.
type InboxClaimer interface {
	ClaimInboxItem(workflowID, id, runnerID string, ttl time.Duration) (claimed bool, err error)
}

// workflowClaimLoader is the optional DurableInboxStore extension that
// lets a restarting runner also reload rows still claimed by itself
// (crash leftovers) without waiting out the claim TTL.
type workflowClaimLoader interface {
	LoadInboxFor(workflowID, runnerID string) ([]DurableInboxItem, error)
}

// claimantSetter is the optional backend hook the engine uses to hand
// the draining identity (runner id + claim TTL) to a claim-aware
// backend. Called by newInbox once per traversal before the first offer.
type claimantSetter interface {
	SetClaimant(runnerID string, ttl time.Duration)
}

// inboxAcker is the optional backend hook the engine calls AFTER an item
// was fully dispatched (node executed, downstream offers persisted) to
// delete the persisted row — the delivery ack.
type inboxAcker interface {
	Ack(id string) error
}

// sliceWriteSetController is the optional backend contract the traversal uses
// after node execution. Implementations collect every downstream inbox write in
// one short transaction and commit it together with the consumed row's ack.
// The initial claim remains a separate lease acquisition before execution; the
// transaction only confirms that lease at commit time.
type sliceWriteSetController interface {
	WriteSetSupported() bool
	BeginWriteSet(ctx context.Context) error
	CommitWriteSet(ackID string, ackSequence int64) error
	RollbackWriteSet() error
	ReleaseWriteSetClaim(id string) error
	RequeueWriteSetItem(item InboxItem, id string)
	// RecordJournalSlice appends the traveller-journal rows for this
	// slice inside the open write-set transaction. Stores without a
	// journal-enabled backend treat it as a no-op.
	RecordJournalSlice(slice *JournalSlice) error
}

// durableEntry pairs a queued item with its persisted row identity ("" =
// transient, never written to the store) and its assigned ordering
// sequence. admittedInWriteSet marks rows inserted by the currently open
// write-set; only those rows are safe to pipeline-claim inside that same
// transaction. Entries retained after a failed/ambiguous commit may be
// phantoms whose inserts rolled back, so they must use the normal dequeue
// claim path instead of aborting the retry's ack transaction.
type durableEntry struct {
	item               InboxItem
	id                 string
	sequence           int64
	preclaimed         bool
	admittedInWriteSet bool
}

// durableInboxBackend is a write-through InboxBackend: every queued
// item lives in an ordered in-memory entry list (preserving the exact
// FIFO semantics of memInboxBackend within a traversal), and items
// targeting durable-marked nodes additionally persist a row on
// enqueue and delete it on removal.
type durableInboxBackend struct {
	workflowID string
	store      DurableInboxStore
	durable    map[string]bool
	// claimant identifies the draining runner for stores that support
	// claims (InboxClaimer); empty keeps the legacy delete-on-dequeue.
	claimant string
	claimTTL time.Duration
	mu       sync.Mutex
	entries  []durableEntry
	pending  map[string]int

	writeSet        InboxWriteSet
	writeSetEntries []durableEntry
	writeSetPending map[string]int
	writeSetOwner   string
	writeSetTTL     time.Duration

	warnSink              func(nodeID, message string)
	warnedUnserializable  map[string]bool
}

// InboxWriteSetStore is the optional DurableInboxStore extension used
// by the engine to commit one slice's inbox writes atomically. The
// InboxWriteSet contract itself is aliased to nodestore.RunInboxWriteSet
// in durable_aliases.go (the implementation lives in nodestore).
type InboxWriteSetStore interface {
	BeginInboxWriteSet(ctx context.Context) (InboxWriteSet, error)
}

// NewDurableInboxBackend creates the backend plugged in via
// WorkflowEngine.DurableInboxStore (or returned from a custom
// InboxBackendFactory). Nodes are marked durable via SetDurableNodes,
// called by newInbox after resolving config.
func NewDurableInboxBackend(workflowID string, store DurableInboxStore) InboxBackend {
	return &durableInboxBackend{
		workflowID:           workflowID,
		store:                store,
		durable:              map[string]bool{},
		pending:              map[string]int{},
		warnedUnserializable: map[string]bool{},
	}
}

// SetDurableNodes records which node inboxes are durable for this run.
// Called by newInbox once per traversal before the first offer. Since
// the always-persisted ruling newInbox passes every node ID — the set
// remains so a custom InboxBackendFactory backend can still mark a
// subset.
func (b *durableInboxBackend) SetDurableNodes(nodes map[string]bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.durable = nodes
}

// SetClaimant implements claimantSetter: the runner id and claim TTL
// used for pending -> claimed transitions at dequeue time.
func (b *durableInboxBackend) SetClaimant(runnerID string, ttl time.Duration) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.claimant = runnerID
	b.claimTTL = ttl
}

// AdmitStored implements storedItemAdmitter: the item re-enters the
// queue carrying its surviving row sequence so dequeue deletes that row.
// Requeued items bypass node inbox capacity and drop/block policy —
// the restart drain admits every surviving row unconditionally, which
// is acceptable (even desirable) since those items were already
// admitted by a previous run and must not be dropped now.
func (b *durableInboxBackend) AdmitStored(item InboxItem, id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.entries = append(b.entries, durableEntry{item: item, id: id, sequence: item.Sequence})
	b.pending[item.NodeID]++
}

// WriteSetSupported reports whether the backing store can transactionally
// commit the post-execution write-set. Custom stores that do not implement
// InboxWriteSetStore keep the legacy per-statement autocommit behavior.
func (b *durableInboxBackend) WriteSetSupported() bool {
	_, ok := b.store.(InboxWriteSetStore)
	return ok
}

func copyDurablePending(in map[string]int) map[string]int {
	out := make(map[string]int, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// BeginWriteSet opens the store transaction and snapshots the in-memory queue
// shape. The snapshot lets a definite pre-commit rollback remove downstream
// entries whose database rows never committed. Node execution has already
// finished by this point, so the transaction never spans user code.
func (b *durableInboxBackend) BeginWriteSet(ctx context.Context) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.writeSet != nil {
		return fmt.Errorf("durable inbox write-set already active")
	}
	factory, ok := b.store.(InboxWriteSetStore)
	if !ok {
		return fmt.Errorf("durable inbox store does not support write-set transactions")
	}
	writeSet, err := factory.BeginInboxWriteSet(ctx)
	if err != nil {
		return err
	}
	b.writeSet = writeSet
	b.writeSetEntries = append([]durableEntry(nil), b.entries...)
	b.writeSetPending = copyDurablePending(b.pending)
	b.writeSetOwner = b.claimant
	b.writeSetTTL = b.claimTTL
	return nil
}

func (b *durableInboxBackend) restoreWriteSetSnapshotLocked() {
	b.entries = append([]durableEntry(nil), b.writeSetEntries...)
	b.pending = copyDurablePending(b.writeSetPending)
}

func (b *durableInboxBackend) clearWriteSetLocked() {
	b.writeSet = nil
	b.writeSetEntries = nil
	b.writeSetPending = nil
	b.writeSetOwner = ""
	b.writeSetTTL = 0
}

func (b *durableInboxBackend) rollbackWriteSetLocked() error {
	writeSet := b.writeSet
	if writeSet == nil {
		return nil
	}
	rollbackErr := writeSet.Rollback()
	b.restoreWriteSetSnapshotLocked()
	b.clearWriteSetLocked()
	return rollbackErr
}

// RecordJournalSlice delegates the journal rows to the open write-set so
// they commit or roll back atomically with the inbox writes. Called by
// the engine after the fan-out loop and before CommitWriteSet.
func (b *durableInboxBackend) RecordJournalSlice(slice *JournalSlice) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.writeSet == nil {
		return fmt.Errorf("durable inbox write-set is not active")
	}
	return b.writeSet.RecordJournalSlice(slice)
}

// RollbackWriteSet rolls back a definite pre-commit failure and restores the
// queue entries snapshot taken at BeginWriteSet. The engine invokes the claim
// release compensation separately because it knows the consumed row
// sequence.
func (b *durableInboxBackend) RollbackWriteSet() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.rollbackWriteSetLocked()
}

// RequeueWriteSetItem returns the consumed row to the front of this
// traversal-local queue after a write-set failure. No new database row is
// inserted: sequence still identifies the original durable row. If an
// ambiguous
// commit actually deleted that row, the later dequeue claim simply misses and
// the local copy is dropped; if the write-set rolled back, the claim succeeds
// and the slice is retried instead of being stranded outside every runner's
// memory queue.
func (b *durableInboxBackend) RequeueWriteSetItem(item InboxItem, id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	entry := durableEntry{item: item, id: id}
	b.entries = append([]durableEntry{entry}, b.entries...)
	b.pending[item.NodeID]++
}

// ReleaseWriteSetClaim reopens the consumed row after a definite local
// rollback. The store implementation applies the owner predicate, so this
// compensation cannot steal a row that another runner has already claimed.
func (b *durableInboxBackend) ReleaseWriteSetClaim(id string) error {
	if id == "" {
		return nil
	}
	releaser, ok := b.store.(interface {
		ReleaseInboxClaim(string, string, string) error
	})
	if !ok {
		return nil
	}
	return releaser.ReleaseInboxClaim(b.workflowID, id, b.claimant)
}

// CommitWriteSet confirms the still-held claim, deletes the consumed row and
// commits every downstream insert buffered since BeginWriteSet. Errors before
// Commit are definite rollbacks and restore the queue snapshot. An error from
// Commit itself is ambiguous (the database may or may not have durably
// committed), so the in-memory entries are retained: rows that did commit can
// be claimed normally, while rows that did not commit simply fail their later
// claim check and are skipped.
func (b *durableInboxBackend) CommitWriteSet(ackID string, ackSequence int64) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	writeSet := b.writeSet
	if writeSet == nil {
		return fmt.Errorf("durable inbox write-set is not active")
	}
	if ackID != "" {
		confirmed, err := writeSet.ConfirmInboxClaim(b.workflowID, ackID, b.writeSetOwner, b.writeSetTTL)
		if err != nil {
			rollbackErr := b.rollbackWriteSetLocked()
			if rollbackErr != nil {
				return fmt.Errorf("confirm inbox claim: %v (rollback: %v)", err, rollbackErr)
			}
			return fmt.Errorf("confirm inbox claim: %w", err)
		}
		if !confirmed {
			rollbackErr := b.rollbackWriteSetLocked()
			if rollbackErr != nil {
				return fmt.Errorf("inbox claim no longer owned by this runner (rollback: %v)", rollbackErr)
			}
			return fmt.Errorf("inbox claim no longer owned by this runner")
		}
		if err := writeSet.DeleteInboxItem(b.workflowID, ackID); err != nil {
			rollbackErr := b.rollbackWriteSetLocked()
			if rollbackErr != nil {
				return fmt.Errorf("ack inbox row in write-set: %v (rollback: %v)", err, rollbackErr)
			}
			return fmt.Errorf("ack inbox row in write-set: %w", err)
		}
	}
	// Pipeline the next row's lease into this slice's commit when possible.
	// This preserves one write commit per steady-state processing slice without
	// holding a transaction or row lock across node execution: the claim
	// commits here, execution starts only after Commit returns. The consumed
	// row is confirmed and acked first, and only a higher-sequence next
	// row is pre-claimed, so concurrent slices touch claim rows in
	// ascending sequence order instead of inviting cross-row lock-order
	// deadlocks on InnoDB. Only rows inserted by this write-set are eligible:
	// entries retained across an ambiguous failure may be phantoms whose
	// inserts rolled back, and pre-claiming one of those would roll back the
	// retry's source-row ack every time.
	if len(b.entries) > 0 && b.entries[0].id != "" && b.entries[0].sequence > ackSequence && !b.entries[0].preclaimed && b.entries[0].admittedInWriteSet && b.writeSetOwner != "" && b.writeSetTTL > 0 {
		preclaimed, err := writeSet.ClaimInboxItem(b.workflowID, b.entries[0].id, b.writeSetOwner, b.writeSetTTL)
		if err != nil {
			rollbackErr := b.rollbackWriteSetLocked()
			if rollbackErr != nil {
				return fmt.Errorf("pre-claim next inbox row: %v (rollback: %v)", err, rollbackErr)
			}
			return fmt.Errorf("pre-claim next inbox row: %w", err)
		}
		if preclaimed {
			b.entries[0].preclaimed = true
		}
	}
	if err := writeSet.Commit(); err != nil {
		// Ambiguous commit outcome: retain memory entries as explained above,
		// but clear optimistic preclaim markers. If the commit really landed,
		// the normal dequeue claim is an owner re-claim; if it did not, the row
		// must be claimed normally before any user code may execute.
		for i := range b.entries {
			b.entries[i].preclaimed = false
			b.entries[i].admittedInWriteSet = false
		}
		b.clearWriteSetLocked()
		return err
	}
	for i := range b.entries {
		b.entries[i].admittedInWriteSet = false
	}
	b.clearWriteSetLocked()
	return nil
}

// Enqueue persists durable-node items first, then appends the entry.
// A payload that is inherently unserializable — a live goja function a
// script attached to the message, channels, cyclic structures — can
// never be persisted, so the entry degrades to memory-only delivery
// (exact Node-RED semantics) instead of being dropped: durability is
// impossible for it by nature, and crash recovery of a half-completed
// message missing its functions would be broken anyway. Transient
// store errors still abort the offer as before.
func (b *durableInboxBackend) Enqueue(item InboxItem) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	entry := durableEntry{item: item, admittedInWriteSet: b.writeSet != nil}
	if b.durable[item.NodeID] && b.store != nil {
		stored := &DurableInboxItem{
			WorkflowID: b.workflowID,
			NodeID:     item.NodeID,
			Payload:    item.Payload,
			EnqueuedAt: time.Now(),
		}
		var err error
		if b.writeSet != nil {
			err = b.writeSet.SaveInboxItem(stored)
		} else {
			err = b.store.SaveInboxItem(stored)
		}
		if err != nil {
			if !errors.Is(err, ErrInboxPayloadNotSerializable) {
				return fmt.Errorf("durable inbox persist failed: %w", err)
			}
			if !b.warnedUnserializable[item.NodeID] {
				b.warnedUnserializable[item.NodeID] = true
				if b.warnSink != nil {
					b.warnSink(item.NodeID, "inbox payload is not serializable (live function or unsupported value in transit) — delivering in memory only, this hop is not crash-durable")
				}
			}
		} else {
			entry.id = stored.ID
			entry.sequence = stored.Sequence
		}
	}
	b.entries = append(b.entries, entry)
	b.pending[item.NodeID]++
	return nil
}

// setWarnSink implements warnSinkSetter — the engine wires its event
// log here so memory-only degradations surface once per node per run.
func (b *durableInboxBackend) setWarnSink(sink func(nodeID, message string)) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.warnSink = sink
}

// Dequeue removes the oldest entry. With a claim-capable store the row
// transitions pending -> claimed here and is deleted later by Ack (after
// dispatch) — a crash in between leaves a reclaimable 'claimed' row. A
// row whose live claim belongs to another runner is skipped locally and
// left for its owner. Stores without claim support keep the legacy
// delete-on-dequeue. Store failures leave the entry queued and surface
// the error so the row cannot be silently dropped.
func (b *durableInboxBackend) Dequeue() (InboxItem, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	claimer, claims := b.store.(InboxClaimer)
	for len(b.entries) > 0 {
		entry := b.entries[0]
		if entry.id != "" {
			if entry.preclaimed {
				// The previous slice committed this row's claim in its write-set.
				// No second autocommit claim is needed before execution.
				entry.item.ID = entry.id
				entry.item.Sequence = entry.sequence
			} else if claims && b.claimant != "" && b.claimTTL > 0 {
				claimed, err := claimer.ClaimInboxItem(b.workflowID, entry.id, b.claimant, b.claimTTL)
				if err != nil {
					return InboxItem{}, false, fmt.Errorf("durable inbox claim failed: %w", err)
				}
				if !claimed {
					// Live claim by another runner — drop the stale
					// local copy; the row stays for its owner.
					b.entries = b.entries[1:]
					b.pending[entry.item.NodeID]--
					continue
				}
				// Keep the row identity on the item so the engine acks
				// (deletes) the row after dispatch completes.
				entry.item.ID = entry.id
				entry.item.Sequence = entry.sequence
			} else {
				if err := b.store.DeleteInboxItem(b.workflowID, entry.id); err != nil {
					return InboxItem{}, false, fmt.Errorf("durable inbox ack failed: %w", err)
				}
			}
		}
		b.entries = b.entries[1:]
		b.pending[entry.item.NodeID]--
		return entry.item, true, nil
	}
	return InboxItem{}, false, nil
}

// Ack implements inboxAcker: the item was fully dispatched — delete its
// persisted row. Only reached for claim-capable stores; legacy stores
// already deleted on dequeue (items leave Dequeue with ID == "").
func (b *durableInboxBackend) Ack(id string) error {
	return b.store.DeleteInboxItem(b.workflowID, id)
}

// RemoveOldest removes the oldest entry for nodeID (drop-oldest
// policy), deleting its persisted row first.
func (b *durableInboxBackend) RemoveOldest(nodeID string) (InboxItem, bool, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for i, entry := range b.entries {
		if entry.item.NodeID != nodeID {
			continue
		}
		if entry.id != "" {
			var err error
			if b.writeSet != nil {
				err = b.writeSet.DeleteInboxItem(b.workflowID, entry.id)
			} else {
				err = b.store.DeleteInboxItem(b.workflowID, entry.id)
			}
			if err != nil {
				return InboxItem{}, false, fmt.Errorf("durable inbox ack failed: %w", err)
			}
		}
		b.entries = append(b.entries[:i], b.entries[i+1:]...)
		b.pending[nodeID]--
		return entry.item, true, nil
	}
	return InboxItem{}, false, nil
}

// Pending reports how many items are queued for nodeID.
func (b *durableInboxBackend) Pending(nodeID string) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.pending[nodeID], nil
}

// Close intentionally does NOT delete persisted rows: entries still
// queued when the traversal ends (stop, crash) are exactly what the
// next run's requeueDurable recovers.
func (b *durableInboxBackend) Close() error {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.rollbackWriteSetLocked()
}

// ParseDurableFlag normalizes an "inboxDurable" config value. It
// accepts booleans, truthy strings ("true"/"yes"/"1"/"on") and
// numbers, matching how loosely-typed editor data arrives.
func ParseDurableFlag(value interface{}) (bool, bool) {
	switch v := value.(type) {
	case bool:
		return v, true
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "true", "yes", "1", "on":
			return true, true
		case "false", "no", "0", "off":
			return false, true
		}
	case float64:
		return v != 0, true
	case int:
		return v != 0, true
	}
	return false, false
}

// PutRunTimer forwards one node-requested timer upsert into the open slice
// write-set. The engine drains these calls after node execution; they are not
// part of the base write-set controller contract because stores without timer
// support simply fail the type assertion.
func (b *durableInboxBackend) PutRunTimer(timer *RunTimer) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.writeSet == nil {
		return fmt.Errorf("durable inbox write-set is not active")
	}
	timerWriteSet, ok := b.writeSet.(RunTimerWriteSet)
	if !ok {
		return fmt.Errorf("durable inbox write-set does not support timers")
	}
	return timerWriteSet.PutRunTimer(timer)
}

// CancelRunTimers forwards a scoped timer cancellation into the open slice
// write-set.
func (b *durableInboxBackend) CancelRunTimers(workflowID, nodeID, group, key string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.writeSet == nil {
		return fmt.Errorf("durable inbox write-set is not active")
	}
	timerWriteSet, ok := b.writeSet.(RunTimerWriteSet)
	if !ok {
		return fmt.Errorf("durable inbox write-set does not support timers")
	}
	return timerWriteSet.CancelRunTimers(workflowID, nodeID, group, key)
}

// CompleteRunTimer forwards the materialized timer acknowledgement into the
// open slice write-set. The fire token prevents an older fire from deleting a
// replacement row that reused the same logical key.
func (b *durableInboxBackend) CompleteRunTimer(timerID, fireToken string) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.writeSet == nil {
		return fmt.Errorf("durable inbox write-set is not active")
	}
	timerWriteSet, ok := b.writeSet.(RunTimerWriteSet)
	if !ok {
		return fmt.Errorf("durable inbox write-set does not support timers")
	}
	return timerWriteSet.CompleteRunTimer(timerID, fireToken)
}
