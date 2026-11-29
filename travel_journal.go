package noderunner

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log"
	"time"

	"github.com/dracory/neat/contracts/database/orm"
	"github.com/dracory/nodebase"
	"github.com/dracory/nodestore"
	"uuid"
)

// This file implements the Phase-1 traveller journal: an observability
// layer around the durable inbox that records message instances,
// lineage edges and append-only travel events WITHOUT changing how
// messages are delivered, claimed or acknowledged. The inbox tables
// stay authoritative; journal rows exist only so operators can answer
// "where has this message been?"
//
// Three tables (see travel_journal_migration.go for DDL):
//   - message_instances — current state per travelling instance
//   - message_travel_events — append-only hop/lifecycle history
//   - message_lineage_edges — many-to-many ancestry (fan-out copies,
//     1:1 transforms, join inputs, synthesized roots)
//
// Identity follows the house pattern: a UUIDv7 string `id` primary key
// plus a database-assigned, unique, monotonically increasing
// `sequence` secondary column for ordering. Instance ids reuse the envelope ID the
// payload already carries (also UUIDv7), so a travelling instance keeps
// one identity across every hop.
//
// Engine-owned identity derivation (nodes never declare lineage):
//   - no input            -> root instance (no parent edge)
//   - 1 in / 1 out        -> transform edge, same logical job continues
//   - 1 in / N out        -> N children with copy edges (fan-out)
//   - 0 out               -> input marked completed/consumed
//   - N in / 1 out (join) -> child gains join-input edges from the
//     engine-tracked parked inputs in addition to its direct parent edge
//
// Writes: hop arrive rows are written inside SaveInboxItem (autocommit
// seeds or the slice write-set transaction). Claim, depart, outcome and
// lineage rows for one dispatch slice are written inside the SAME
// write-set transaction via RecordJournalSlice, so a mid-slice failure
// rolls the journal back together with the inbox writes. Release events
// after a rolled-back slice are written autocommit — there is no open
// transaction at that point by definition.

// Table names.
const (
	messageInstancesTable    = "message_instances"
	messageTravelEventsTable = "message_travel_events"
	messageLineageEdgesTable = "message_lineage_edges"
)

// Instance states recorded on message_instances.
const (
	instanceStateQueued    = "queued"
	instanceStateClaimed   = "claimed"
	instanceStateParked    = "parked"
	instanceStateCompleted = "completed"
	instanceStateFailed    = "failed"
)

// Travel event types.
const (
	eventCreated   = "created"   // root instance first persisted
	eventArrived   = "arrived"   // instance persisted at a node inbox
	eventClaimed   = "claimed"   // runner claimed the inbox row (lifecycle tier)
	eventDeparted  = "departed"  // instance emitted toward a downstream node
	eventReleased  = "released"  // claim released after a rolled-back slice (lifecycle tier)
	eventCompleted = "completed" // input consumed successfully
	eventFailed    = "failed"    // slice failed (node error or quota)
)

// Lineage edge types.
const (
	edgeCopy        = "copy"        // fan-out branch
	edgeTransform   = "transform"   // 1:1 continuation
	edgeJoinInput   = "join-input"  // many-to-one provenance
	edgeSynthesized = "synthesized" // new message with causal ancestry
)

// Journal event granularity tiers (GOD ruling: hop + claim/release
// lifecycle, configurable). "minimal" is the default.
const (
	JournalEventMinimal   = "minimal"   // arrived, departed, completed, failed
	JournalEventLifecycle = "lifecycle" // minimal + claimed + released
	JournalEventVerbose   = "verbose"   // lifecycle + created + emitted detail
)

// Journal payload capture tiers (GOD ruling: payload-on-change,
// configurable). "on-change" is the default.
const (
	JournalPayloadHash     = "hash"      // payload hash + size only
	JournalPayloadOnChange = "on-change" // hash+size, plus payload text when it differs from the parent instance
	JournalPayloadFull     = "full"      // payload text on every row
)

// JournalOptions controls the observability journal. Enabled is the
// explicit enable/disable flag: when false no journal rows are written
// regardless of the other fields (operators can turn journaling off
// without code changes). Retention bounds history: SweepJournal deletes
// rows older than the window; the DefaultJournalRetention is applied
// whenever Retention <= 0 so events are never retained without limit.
type JournalOptions struct {
	Enabled     bool
	EventTier   string
	PayloadTier string
	Retention   time.Duration
}

// DefaultJournalRetention is the documented default retention window.
const DefaultJournalRetention = 30 * 24 * time.Hour

func (o JournalOptions) normalized() JournalOptions {
	if o.EventTier == "" {
		o.EventTier = JournalEventMinimal
	}
	if o.PayloadTier == "" {
		o.PayloadTier = JournalPayloadOnChange
	}
	if o.Retention <= 0 {
		o.Retention = DefaultJournalRetention
	}
	return o
}

// eventEnabled reports whether eventType is written at the configured tier.
func (o JournalOptions) eventEnabled(eventType string) bool {
	switch o.EventTier {
	case JournalEventVerbose:
		return true
	case JournalEventLifecycle:
		switch eventType {
		case eventClaimed, eventReleased:
			return true
		case eventCreated:
			return false
		}
		return true
	default: // minimal
		switch eventType {
		case eventArrived, eventDeparted, eventCompleted, eventFailed:
			return true
		}
		return false
	}
}

// journalAggregatingNodeTypes are node types that park inputs across
// slices before emitting once (many-to-one). Only inputs consumed by
// these types enter the engine-tracked parked set used for join-input
// lineage; zero output from any other node is a plain consume.
var journalAggregatingNodeTypes = map[string]bool{
	"join":      true,
	"batch":     true,
	"sort":      true,
	"aggregate": true,
	"group":     true,
}

// deriveIdentityRule is the pure engine-owned identity decision, kept
// separate so the rules are table-testable: given how many inputs a
// slice consumed and how many distinct outputs it emitted, what does
// the output instance's lineage look like?
//   - inputs == 0: the emitted instance is a root (no edge)
//   - outputs == 0: the input is consumed (no edge)
//   - inputs == 1 && outputs == 1: transform
//   - inputs == 1 && outputs > 1: copy (fan-out)
//   - inputs > 1: join-input edges from the extra parked inputs plus the
//     direct parent edge (transform when it is the only emit, copy when
//     the slice also fans out)
func deriveIdentityRule(inputs, outputs int) string {
	switch {
	case inputs == 0:
		return "root"
	case outputs == 0:
		return "consumed"
	case inputs > 1:
		return edgeJoinInput
	case outputs > 1:
		return edgeCopy
	default:
		return edgeTransform
	}
}

// journalEmitted is one downstream child offered during a slice.
type journalEmitted struct {
	ToNodeID   string
	Port       string
	InstanceID string // clone envelope ID
	ParentID   string // metadata.parentMsgId
	Payload    nodestore.MessageInterface
}

// JournalSlice carries the dispatch facts of one processed slice from
// the engine to the journal writer: the consumed input, every emitted
// downstream child, the slice outcome and any parked (join) inputs the
// emitted children inherit from.
type JournalSlice struct {
	WorkflowID   string
	NodeID       string
	RunnerID     string
	InstanceID   string // consumed input instance (envelope ID)
	InputClaimed bool   // the inbox row rode the claim lifecycle
	Emitted      []journalEmitted
	Parked       []string // parked input instance IDs consumed by this emit
	InputParked  bool     // zero-output input parked by an aggregating node
	Err          string   // non-empty marks the slice failed
}

// journalInstanceRow is the message_instances row shape.
type journalInstanceRow struct {
	ID           string `db:"id"`
	Sequence     int64  `db:"sequence"`
	WorkflowID   string `db:"workflow_id"`
	RootID       string `db:"root_id"`
	ParentID     string `db:"parent_instance_id"`
	LocationNode string `db:"location_node_id"`
	State        string `db:"state"`
	PayloadHash  string `db:"payload_hash"`
	PayloadSize  int64  `db:"payload_size"`
	Payload      string `db:"payload"`
	ClaimOwner   string `db:"claim_owner"`
	ClaimExpires string `db:"claim_expires_at"`
	CreatedAt    string `db:"created_at"`
	UpdatedAt    string `db:"updated_at"`
}

func (journalInstanceRow) TableName() string { return messageInstancesTable }

// journalEventRow is the message_travel_events row shape.
type journalEventRow struct {
	ID          string `db:"id"`
	Sequence    int64  `db:"sequence"`
	InstanceID  string `db:"instance_id"`
	RootID      string `db:"root_id"`
	WorkflowID  string `db:"workflow_id"`
	EventType   string `db:"event_type"`
	FromNode    string `db:"from_node_id"`
	ToNode      string `db:"to_node_id"`
	Port        string `db:"port"`
	RunnerID    string `db:"runner_id"`
	Reason      string `db:"reason"`
	PayloadHash string `db:"payload_hash"`
	PayloadSize int64  `db:"payload_size"`
	Payload     string `db:"payload"`
	CreatedAt   string `db:"created_at"`
}

func (journalEventRow) TableName() string { return messageTravelEventsTable }

// journalEdgeRow is the message_lineage_edges row shape.
type journalEdgeRow struct {
	ID         string `db:"id"`
	Sequence   int64  `db:"sequence"`
	ParentID   string `db:"parent_instance_id"`
	ChildID    string `db:"child_instance_id"`
	EdgeType   string `db:"edge_type"`
	Ordinal    int64  `db:"ordinal"`
	WorkflowID string `db:"workflow_id"`
	CreatedAt  string `db:"created_at"`
}

func (journalEdgeRow) TableName() string { return messageLineageEdgesTable }

// journalWriter issues journal statements through one neat query handle —
// the connection pool for autocommit writes or the slice write-set
// transaction for slice-atomic writes.
type journalWriter struct {
	q      orm.Query
	driver string
	opts   JournalOptions
}

// parentMsgID extracts the producing instance's envelope ID from a
// payload's lineage metadata (stamped by the payload clone helper on
// every fan-out copy).
func parentMsgID(p nodestore.MessageInterface) string {
	if p == nil || p.GetMetadata() == nil {
		return ""
	}
	s, _ := p.GetMetadata()["parentMsgId"].(string)
	return s
}

// payloadCapture returns the hash, serialized size and — depending on
// the payload tier — the serialized payload text. On-change stores the
// payload only when the hash differs from the parent's (or the instance
// is a root), so an unmodified hop stays cheap while a transforming hop
// keeps its payload for debugging.
func (w journalWriter) payloadCapture(msg nodestore.MessageInterface, parentHash string) (hash string, size int64, text string, err error) {
	if msg == nil {
		return "", 0, "", nil
	}
	var raw string
	if msg.GetPayload() != nil {
		encoded, merr := nodestore.MarshalPayloadJSON(msg.GetPayload())
		if merr != nil {
			return "", 0, "", merr
		}
		raw = string(encoded)
	}
	sum := sha256.Sum256([]byte(raw))
	hash = hex.EncodeToString(sum[:])
	size = int64(len(raw))
	switch w.opts.PayloadTier {
	case JournalPayloadFull:
		text = raw
	case JournalPayloadOnChange:
		if parentHash == "" || parentHash != hash {
			text = raw
		}
	}
	return hash, size, text, nil
}

// parentHash reads the stored payload hash of an instance row, if any.
func (w journalWriter) instanceHash(id string) (string, error) {
	if id == "" {
		return "", nil
	}
	selectStatement := "SELECT payload_hash FROM " + messageInstancesTable + " WHERE id = " + neatSQLPlaceholder(w.driver, 1)
	var scanned any
	err := w.q.Raw(selectStatement, id).Scan(&scanned)
	if isNeatNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	row, ok := scanned.(map[string]any)
	if !ok {
		return "", fmt.Errorf("unexpected instance hash scan shape %T", scanned)
	}
	return scanStringValue(row["payload_hash"]), nil
}

// instanceRoot reads an instance's root id so children inherit it.
func (w journalWriter) instanceRoot(id string) (string, error) {
	if id == "" {
		return "", nil
	}
	selectStatement := "SELECT root_id FROM " + messageInstancesTable + " WHERE id = " + neatSQLPlaceholder(w.driver, 1)
	var scanned any
	err := w.q.Raw(selectStatement, id).Scan(&scanned)
	if isNeatNotFound(err) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	row, ok := scanned.(map[string]any)
	if !ok {
		return "", fmt.Errorf("unexpected instance root scan shape %T", scanned)
	}
	root := scanStringValue(row["root_id"])
	if root == "" {
		return id, nil
	}
	return root, nil
}

// upsertInstance refreshes the mutable columns of an existing instance
// row or inserts it when absent. Returns whether the row already existed.
func (w journalWriter) upsertInstance(inst *journalInstanceRow) error {
	update := "UPDATE " + messageInstancesTable +
		" SET location_node_id = ?, state = ?, payload_hash = ?, payload_size = ?, claim_owner = ?, claim_expires_at = ?, updated_at = ? WHERE id = ?"
	update = neatSQLRebind(w.driver, update)
	res, err := w.q.Exec(update,
		inst.LocationNode, inst.State, inst.PayloadHash, inst.PayloadSize,
		inst.ClaimOwner, inst.ClaimExpires, inst.UpdatedAt, inst.ID)
	if err != nil {
		return err
	}
	if res.RowsAffected > 0 {
		return nil
	}
	// INSERTs carry the instance's explicit UUIDv7 id (its envelope ID)
	// and omit sequence so the database assigns the monotonic
	// secondary.
	if w.opts.PayloadTier == JournalPayloadHash {
		inst.Payload = ""
	}
	cols := "id, workflow_id, root_id, parent_instance_id, location_node_id, state, payload_hash, payload_size, payload, claim_owner, claim_expires_at, created_at, updated_at"
	insert := "INSERT INTO " + messageInstancesTable + " (" + cols + ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)"
	insert = neatSQLRebind(w.driver, insert)
	payloadArg := any(nil)
	if inst.Payload != "" {
		payloadArg = inst.Payload
	}
	_, err = w.q.Exec(insert,
		inst.ID, inst.WorkflowID, inst.RootID, inst.ParentID, inst.LocationNode, inst.State,
		inst.PayloadHash, inst.PayloadSize, payloadArg, inst.ClaimOwner, inst.ClaimExpires,
		inst.CreatedAt, inst.UpdatedAt)
	return err
}

// setInstanceState updates only the mutable state/claim columns.
func (w journalWriter) setInstanceState(id, state, claimOwner, claimExpires, at string) error {
	if id == "" {
		return nil
	}
	update := "UPDATE " + messageInstancesTable +
		" SET state = ?, claim_owner = ?, claim_expires_at = ?, updated_at = ? WHERE id = ?"
	update = neatSQLRebind(w.driver, update)
	_, err := w.q.Exec(update, state, claimOwner, claimExpires, at, id)
	return err
}

// recordEvent appends one immutable travel event when the tier allows it.
func (w journalWriter) recordEvent(ev *journalEventRow) error {
	if !w.opts.eventEnabled(ev.EventType) {
		return nil
	}
	cols := "id, instance_id, root_id, workflow_id, event_type, from_node_id, to_node_id, port, runner_id, reason, payload_hash, payload_size, payload, created_at"
	insert := "INSERT INTO " + messageTravelEventsTable + " (" + cols + ") VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)"
	insert = neatSQLRebind(w.driver, insert)
	payloadArg := any(nil)
	if ev.Payload != "" {
		payloadArg = ev.Payload
	}
	_, err := w.q.Exec(insert,
		uuid.NewV7().String(),
		ev.InstanceID, ev.RootID, ev.WorkflowID, ev.EventType, ev.FromNode, ev.ToNode,
		ev.Port, ev.RunnerID, ev.Reason, ev.PayloadHash, ev.PayloadSize, payloadArg, ev.CreatedAt)
	return err
}

// addEdge appends one lineage edge.
func (w journalWriter) addEdge(parentID, childID, edgeType, workflowID, at string, ordinal int64) error {
	if parentID == "" || childID == "" {
		return nil
	}
	insert := "INSERT INTO " + messageLineageEdgesTable +
		" (id, parent_instance_id, child_instance_id, edge_type, ordinal, workflow_id, created_at) VALUES (?,?,?,?,?,?,?)"
	insert = neatSQLRebind(w.driver, insert)
	_, err := w.q.Exec(insert, uuid.NewV7().String(), parentID, childID, edgeType, ordinal, workflowID, at)
	return err
}

// journalEnabled reports whether the store should write journal rows.
func (s *NeatInboxStore) journalEnabled() bool {
	return s != nil && s.journal.Enabled
}

// SetJournalOptions installs the journal configuration resolved by the
// engine for this store. Called once per traversal start; options are
// deployment configuration and identical across traversals in practice.
func (s *NeatInboxStore) SetJournalOptions(opts JournalOptions) {
	s.journal = opts.normalized()
}

// JournalOptions returns the store's current normalized journal config.
func (s *NeatInboxStore) JournalOptions() JournalOptions {
	return s.journal.normalized()
}

// journalWriterFor returns a writer bound to the supplied query handle,
// or nil when journaling is disabled on this store.
func (s *NeatInboxStore) journalWriterFor(q orm.Query) *journalWriter {
	if !s.journalEnabled() {
		return nil
	}
	return &journalWriter{q: q, driver: s.driver, opts: s.journal.normalized()}
}

// journalArrive records the hop-arrival side of one persisted inbox
// item: the instance row (created or relocated to this node, state
// queued) plus the immutable arrived event. It runs on whichever handle
// persisted the inbox row, so autocommit seeds and write-set fan-out
// rows are journaled with the same atomicity as the hop itself.
func (w journalWriter) journalArrive(item *DurableInboxItem, at time.Time) error {
	if item == nil || item.Payload == nil {
		return nil
	}
	instanceID := item.Payload.GetID()
	if instanceID == "" {
		return nil
	}
	// A recorded parent that has no instance row is a phantom reference
	// (e.g. a caller-fabricated envelope ID) — the instance is a root.
	parentID := parentMsgID(item.Payload)
	rootID := instanceID
	if parentID != "" {
		resolved, err := w.instanceRoot(parentID)
		if err != nil {
			return err
		}
		if resolved != "" {
			rootID = resolved
		} else {
			parentID = ""
		}
	}
	parentHash, err := w.instanceHash(parentID)
	if err != nil {
		return err
	}
	hash, size, text, err := w.payloadCapture(item.Payload, parentHash)
	if err != nil {
		return err
	}
	nowText := formatPortableSQLTime(at)
	inst := &journalInstanceRow{
		ID:           instanceID,
		WorkflowID:   item.WorkflowID,
		RootID:       rootID,
		ParentID:     parentID,
		LocationNode: item.NodeID,
		State:        instanceStateQueued,
		PayloadHash:  hash,
		PayloadSize:  size,
		Payload:      text,
		CreatedAt:    nowText,
		UpdatedAt:    nowText,
	}
	if err := w.upsertInstance(inst); err != nil {
		return fmt.Errorf("journal instance upsert: %w", err)
	}
	eventType := eventArrived
	if parentID == "" {
		// A payload with no producing instance is a root — record its
		// birth as well at verbose tier.
		if err := w.recordEvent(&journalEventRow{
			InstanceID: instanceID, RootID: rootID, WorkflowID: item.WorkflowID,
			EventType: eventCreated, ToNode: item.NodeID,
			PayloadHash: hash, PayloadSize: size, Payload: text, CreatedAt: nowText,
		}); err != nil {
			return fmt.Errorf("journal created event: %w", err)
		}
		eventType = eventArrived
	}
	if err := w.recordEvent(&journalEventRow{
		InstanceID: instanceID, RootID: rootID, WorkflowID: item.WorkflowID,
		EventType: eventType, ToNode: item.NodeID,
		PayloadHash: hash, PayloadSize: size, Payload: text, CreatedAt: nowText,
	}); err != nil {
		return fmt.Errorf("journal arrived event: %w", err)
	}
	return nil
}

// JournalArrived is the autocommit arrival journal used when an item is
// persisted outside a write-set (traversal seeds). Write-set inserts use
// the identical writer bound to the transaction handle instead.
func (s *NeatInboxStore) JournalArrived(item *DurableInboxItem) error {
	w := s.journalWriterFor(s.db.Query())
	if w == nil {
		return nil
	}
	return w.journalArrive(item, time.Now().UTC())
}

// JournalReleased appends a released event outside any transaction — the
// release compensation by definition runs after the slice transaction
// was already rolled back.
func (s *NeatInboxStore) JournalReleased(workflowID, instanceID, nodeID, runnerID, reason string) error {
	if !s.journalEnabled() || instanceID == "" {
		return nil
	}
	opts := s.journal.normalized()
	if !opts.eventEnabled(eventReleased) {
		return nil
	}
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	root, err := s.journalWriterFor(s.db.Query()).instanceRoot(instanceID)
	if err != nil {
		return err
	}
	if root == "" {
		root = instanceID
	}
	nowText := formatPortableSQLTime(time.Now().UTC())
	insert := "INSERT INTO " + messageTravelEventsTable +
		" (id, instance_id, root_id, workflow_id, event_type, to_node_id, runner_id, reason, created_at) VALUES (?,?,?,?,?,?,?,?,?)"
	insert = neatSQLRebind(s.driver, insert)
	_, err = s.db.Query().Exec(insert, uuid.NewV7().String(), instanceID, root, workflowID, eventReleased, nodeID, runnerID, reason, nowText)
	if err != nil {
		return err
	}
	return s.journalWriterFor(s.db.Query()).setInstanceState(instanceID, instanceStateQueued, "", "", nowText)
}

// recordSlice writes the engine-collected dispatch facts for one slice
// through the bound handle (the write-set transaction, so the journal
// commits or rolls back atomically with the inbox writes).
func (w journalWriter) recordSlice(slice *JournalSlice) error {
	nowText := formatPortableSQLTime(time.Now().UTC())
	input := slice.InstanceID

	// Claim lifecycle (lifecycle tier): the consumed row was claimed
	// before execution; record the receipt inside the same commit.
	if slice.InputClaimed && input != "" {
		if err := w.recordEvent(&journalEventRow{
			InstanceID: input, RootID: input, WorkflowID: slice.WorkflowID,
			EventType: eventClaimed, ToNode: slice.NodeID, RunnerID: slice.RunnerID,
			CreatedAt: nowText,
		}); err != nil {
			return fmt.Errorf("journal claimed event: %w", err)
		}
		if err := w.setInstanceState(input, instanceStateClaimed, slice.RunnerID, "", nowText); err != nil {
			return fmt.Errorf("journal instance claim state: %w", err)
		}
	}

	// Lineage + depart events for every emitted child. The direct parent
	// is the consumed input instance (the dispatch fact), so all children
	// of one fan-out slice are copies and a lone emission is a transform
	// continuation.
	emittedCount := len(slice.Emitted)
	for i, em := range slice.Emitted {
		childID := em.InstanceID
		if childID == "" {
			continue
		}
		parentID := em.ParentID
		edgeType := ""
		switch {
		case input != "":
			parentID = input
			if emittedCount > 1 {
				edgeType = edgeCopy
			} else {
				edgeType = edgeTransform
			}
		case parentID != "":
			// No consumed input but the clone records causal ancestry —
			// a synthesized message (e.g. a trigger-fabricated lineage).
			edgeType = edgeSynthesized
		}
		if err := w.addEdge(parentID, childID, edgeType, slice.WorkflowID, nowText, int64(i)); err != nil {
			return fmt.Errorf("journal lineage edge: %w", err)
		}
		// Join inputs: parked instances the engine tracked for this node
		// gain join-input edges to the emitted child.
		if len(slice.Parked) > 0 {
			for ordinal, parkedID := range slice.Parked {
				if parkedID == "" || parkedID == parentID {
					continue
				}
				if err := w.addEdge(parkedID, childID, edgeJoinInput, slice.WorkflowID, nowText, int64(ordinal)); err != nil {
					return fmt.Errorf("journal join-input edge: %w", err)
				}
				if err := w.setInstanceState(parkedID, instanceStateCompleted, "", "", nowText); err != nil {
					return fmt.Errorf("journal parked instance consume: %w", err)
				}
			}
		}
		// Depart event on the parent records the hop destination.
		if parentID != "" {
			if err := w.recordEvent(&journalEventRow{
				InstanceID: parentID, RootID: "", WorkflowID: slice.WorkflowID,
				EventType: eventDeparted, FromNode: slice.NodeID, ToNode: em.ToNodeID,
				Port: em.Port, RunnerID: slice.RunnerID, CreatedAt: nowText,
			}); err != nil {
				return fmt.Errorf("journal departed event: %w", err)
			}
		}
	}

	// Outcome on the consumed input.
	if input != "" {
		eventType := eventCompleted
		state := instanceStateCompleted
		reason := ""
		if slice.Err != "" {
			eventType = eventFailed
			state = instanceStateFailed
			reason = slice.Err
		} else if slice.InputParked {
			// Aggregating node consumed the input into its window; the
			// instance waits for the later join emit.
			state = instanceStateParked
		}
		if err := w.recordEvent(&journalEventRow{
			InstanceID: input, RootID: input, WorkflowID: slice.WorkflowID,
			EventType: eventType, ToNode: slice.NodeID, RunnerID: slice.RunnerID,
			Reason: reason, CreatedAt: nowText,
		}); err != nil {
			return fmt.Errorf("journal outcome event: %w", err)
		}
		if err := w.setInstanceState(input, state, "", "", nowText); err != nil {
			return fmt.Errorf("journal instance outcome state: %w", err)
		}
	}
	return nil
}

// SweepJournal deletes journal history older than the retention window
// for this store: events past the window, edges whose endpoints have
// aged out, and terminal-state instances past the window. Bounded: one
// indexed delete per table per call. A Retention <= 0 normalizes to
// DefaultJournalRetention — history is never unbounded.
func (s *NeatInboxStore) SweepJournal(ctx context.Context) error {
	opts := s.journal.normalized()
	cutoff := formatPortableSQLTime(time.Now().UTC().Add(-opts.Retention))
	locked := s.lockSQLiteWrite()
	defer s.unlockSQLiteWrite(locked)
	for _, stmt := range []string{
		"DELETE FROM " + messageTravelEventsTable + " WHERE created_at < ?",
		"DELETE FROM " + messageLineageEdgesTable + " WHERE created_at < ?",
		"DELETE FROM " + messageInstancesTable + " WHERE updated_at < ? AND state IN ('" +
			instanceStateCompleted + "','" + instanceStateFailed + "')",
	} {
		if _, err := s.db.Query().Exec(neatSQLRebind(s.driver, stmt), cutoff); err != nil {
			return fmt.Errorf("journal sweep on %s: %w", s.driver, err)
		}
	}
	return nil
}

// deleteWorkflowJournal cascades journal rows on workflow deletion —
// the retention policy's second half (time sweep + cascade-on-delete).
func (s *NeatInboxStore) deleteWorkflowJournal(workflowID string) error {
	if s == nil || s.db == nil {
		return nil
	}
	for _, table := range []string{messageTravelEventsTable, messageLineageEdgesTable, messageInstancesTable} {
		statement := "DELETE FROM " + table + " WHERE workflow_id = ?"
		if _, err := s.db.Query().Exec(neatSQLRebind(s.driver, statement), workflowID); err != nil {
			return fmt.Errorf("journal cascade delete %s on %s: %w", table, s.driver, err)
		}
	}
	return nil
}

// journalRuntime is the per-traversal journal state: the resolved
// options plus access to the engine-tracked parked inputs per node that
// feed join-input lineage. Parked sets live on the engine (not the
// traversal) because a join consumes inputs across many traversals; they
// are bounded so a long-running aggregating node cannot grow without
// limit, and dropped on workflow stop.
type journalRuntime struct {
	engine     *WorkflowEngine
	workflowID string
	opts       JournalOptions
}

const journalMaxParked = 256

// park records a zero-output input instance for a later join.
func (j *journalRuntime) park(nodeID, nodeType, instanceID string) {
	if j == nil || instanceID == "" || !journalAggregatingNodeTypes[nodeType] {
		return
	}
	j.engine.travelParkedMu.Lock()
	defer j.engine.travelParkedMu.Unlock()
	byNode := j.engine.travelParked[j.workflowID]
	if byNode == nil {
		byNode = map[string][]string{}
		j.engine.travelParked[j.workflowID] = byNode
	}
	list := byNode[nodeID]
	if len(list) >= journalMaxParked {
		list = list[1:]
	}
	byNode[nodeID] = append(list, instanceID)
}

// takeParked drains the parked set for nodeID on its first emit.
func (j *journalRuntime) takeParked(nodeID string) []string {
	if j == nil {
		return nil
	}
	j.engine.travelParkedMu.Lock()
	defer j.engine.travelParkedMu.Unlock()
	byNode := j.engine.travelParked[j.workflowID]
	if byNode == nil {
		return nil
	}
	list := byNode[nodeID]
	delete(byNode, nodeID)
	return list
}

// logJournalError reports a non-fatal autocommit journal failure. Journal
// writes inside the write-set propagate errors (atomicity); writes that
// happen outside any transaction must never break delivery.
func logJournalError(context, err string) {
	log.Printf("warning: traveller journal %s failed: %s", context, err)
}

// journalOptionsFor resolves the effective journal options for a
// workflow: engine TravelJournal fields overridden by the workflow view
// keys "journalEnabled", "journalEventTier", "journalPayloadTier" and
// "journalRetentionSeconds".
func (e *WorkflowEngine) journalOptionsFor(workflow nodestore.WorkflowInterface) JournalOptions {
	opts := e.TravelJournal.normalized()
	if workflow == nil || workflow.GetView() == nil {
		return opts
	}
	view := workflow.GetView()
	if raw, ok := view["journalEnabled"]; ok {
		if b, ok := raw.(bool); ok {
			opts.Enabled = b
		} else if f, err := nodebase.ToFloat(raw); err == nil {
			opts.Enabled = f != 0
		}
	}
	if s, ok := view["journalEventTier"].(string); ok && s != "" {
		opts.EventTier = s
	}
	if s, ok := view["journalPayloadTier"].(string); ok && s != "" {
		opts.PayloadTier = s
	}
	if raw, ok := view["journalRetentionSeconds"]; ok {
		if f, err := nodebase.ToFloat(raw); err == nil && f > 0 {
			opts.Retention = time.Duration(f) * time.Second
		}
	}
	return opts.normalized()
}

// newJournalRuntime installs the resolved options on the store and
// returns the per-traversal journal state (parked-input tracking for
// join lineage). Nil means no journal writes this traversal — either
// disabled by configuration or the store cannot journal.
func (e *WorkflowEngine) newJournalRuntime(workflow nodestore.WorkflowInterface) *journalRuntime {
	configurator, ok := e.DurableInboxStore.(interface {
		SetJournalOptions(JournalOptions)
	})
	if !ok {
		return nil
	}
	opts := e.journalOptionsFor(workflow)
	// Always push the resolved options: a store shared between engines
	// must not keep journaling for a workflow that turned it off.
	configurator.SetJournalOptions(opts)
	if !opts.Enabled {
		return nil
	}
	// Bounded retention sweep, at most once per hour per engine.
	if sweeper, ok := e.DurableInboxStore.(interface {
		SweepJournal(context.Context) error
	}); ok {
		last := e.travelJournalSweepAt.Load()
		now := time.Now()
		if last == 0 || now.UnixNano()-last > int64(time.Hour) {
			if e.travelJournalSweepAt.CompareAndSwap(last, now.UnixNano()) {
				if err := sweeper.SweepJournal(context.Background()); err != nil {
					logJournalError("retention sweep", err.Error())
				}
			}
		}
	}
	return &journalRuntime{engine: e, workflowID: workflow.GetID(), opts: opts}
}

// recordJournalSlice hands the assembled slice facts to the write-set.
func (e *WorkflowEngine) recordJournalSlice(writeSet sliceWriteSetController, slice *JournalSlice) error {
	if writeSet == nil || slice == nil {
		return nil
	}
	return writeSet.RecordJournalSlice(slice)
}

// journalReleased appends an autocommit released event after the slice
// claim was reopened. Failures are logged, never fatal — no transaction
// is open at this point by definition.
func (e *WorkflowEngine) journalReleased(travel *journalRuntime, workflowID string, in nodestore.MessageInterface, nodeID, reason string) {
	if travel == nil || in == nil || in.GetID() == "" {
		return
	}
	releaser, ok := e.DurableInboxStore.(interface {
		JournalReleased(workflowID, instanceID, nodeID, runnerID, reason string) error
	})
	if !ok {
		return
	}
	if err := releaser.JournalReleased(workflowID, in.GetID(), nodeID, e.runnerID(), reason); err != nil {
		logJournalError("released event", err.Error())
	}
}
