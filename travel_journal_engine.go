package noderunner

import (
	"context"
	"log"
	"time"

	"github.com/dracory/nodebase"
	"github.com/dracory/nodestore"
)

// Engine-side traveller-journal state (extracted when journal
// persistence moved to nodestore's entity types under the
// storage-ownership ruling). This file owns only engine behaviour:
// identity-derivation rules, parked-input tracking for join lineage and
// option resolution. All persistence lives in nodestore.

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

// journalStagingNodeTypes are node types whose Execute stages the consumed
// traveller into their own dedicated drainer and returns nil. The consumed
// input is held, not completed: the queue/checkpoint's own SaveInboxItem has
// already re-queued the same traveller entity at the staging node, so the
// generic slice ack must not clear it.
var journalStagingNodeTypes = map[string]bool{
	"queue":      true,
	"checkpoint": true,
}

// deriveIdentityRule is the pure engine-owned identity decision, kept
// separate so the rules are table-testable.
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
	store      *nodestore.EntityInboxStore
}

// enabled reports whether this traversal writes journal entities. The
// runtime may exist while disabled: its store view still carries the
// disabled options so a shared base store cannot leak another
// traversal's configuration into this workflow.
func (j *journalRuntime) enabled() bool {
	return j != nil && j.opts.Enabled
}

// traveller reports whether this traversal's store view executes the
// Phase-2 authoritative location path: traveller journal-instance
// entities are the queue rows.
func (j *journalRuntime) traveller() bool {
	return j != nil && j.store != nil && j.store.TravellerExecution()
}

// active reports whether the traveller machinery must run for this
// traversal — observability journal enabled OR authoritative location
// execution. Identity stamping, slice facts and parked-input tracking
// are required for correctness on the traveller path, not only for
// observability.
func (j *journalRuntime) active() bool {
	return j.enabled() || j.traveller()
}

const journalMaxParked = 256

// travellerInstanceID returns the logical journal identity for a payload. A
// missing stamp falls back to the envelope ID for pre-journal rows and is
// stamped immediately so downstream clones inherit one stable identity.
func travellerInstanceID(p nodestore.MessageInterface) string {
	if p == nil {
		return ""
	}
	if id := nodestore.TravelInstanceID(p); id != "" {
		return id
	}
	id := p.GetID()
	if id == "" {
		id = nodebase.GenerateID()
	}
	nodestore.SetTravelInstanceID(p, id)
	return id
}

// stampChildTraveller applies the approved identity rule before an offer is
// persisted: one-to-one keeps the logical instance; fan-out, join and root
// children receive fresh logical instances while the envelope clone keeps its
// own unique envelope ID.
func stampChildTraveller(child nodestore.MessageInterface, rule, inputID string) {
	if child == nil {
		return
	}
	childID := nodebase.GenerateID()
	parentID := ""
	if rule == edgeTransform {
		childID = inputID
		parentID = inputID
	} else if inputID != "" {
		parentID = inputID
	}
	nodestore.SetTravelInstanceID(child, childID)
	nodestore.SetTravelParentInstanceID(child, parentID)
}

// restoreParked loads persisted parked journal instances once per workflow.
// This preserves observational join lineage across runner restarts without
// making the journal authoritative for delivery.
func (j *journalRuntime) restoreParked(ctx context.Context) {
	if j == nil || j.store == nil {
		return
	}
	j.engine.travelParkedMu.Lock()
	loaded := j.engine.travelParkedLoaded[j.workflowID]
	j.engine.travelParkedMu.Unlock()
	if loaded {
		return
	}

	parked, err := j.store.ParkedJournalInstances(ctx, j.workflowID)
	if err != nil {
		logJournalError("parked restore", err.Error())
		return
	}
	j.engine.travelParkedMu.Lock()
	defer j.engine.travelParkedMu.Unlock()
	j.engine.travelParkedLoaded[j.workflowID] = true
	byNode := j.engine.travelParked[j.workflowID]
	if byNode == nil {
		byNode = map[string][]string{}
		j.engine.travelParked[j.workflowID] = byNode
	}
	for nodeID, ids := range parked {
		for _, id := range ids {
			if len(byNode[nodeID]) >= journalMaxParked {
				break
			}
			duplicate := false
			for _, existing := range byNode[nodeID] {
				if existing == id {
					duplicate = true
					break
				}
			}
			if !duplicate {
				byNode[nodeID] = append(byNode[nodeID], id)
			}
		}
	}
}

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
	for _, existing := range list {
		if existing == instanceID {
			return
		}
	}
	if len(list) >= journalMaxParked {
		list = list[1:]
	}
	byNode[nodeID] = append(list, instanceID)
}

// peekParked returns the current parked inputs without draining them. The
// write-set must see this list before commit, but a rollback must leave the
// parked set intact for the retried slice.
func (j *journalRuntime) peekParked(nodeID string) []string {
	if j == nil {
		return nil
	}
	j.engine.travelParkedMu.Lock()
	defer j.engine.travelParkedMu.Unlock()
	list := j.engine.travelParked[j.workflowID][nodeID]
	return append([]string(nil), list...)
}

// takeParked drains the parked set after the journal/inbox write-set commits.
// Draining earlier would lose join lineage on rollback.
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
	opts := e.TravelJournal.Normalized()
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
	return opts.Normalized()
}

// newJournalRuntime resolves the workflow options into an isolated
// per-traversal store view and returns the journal state (parked-input
// tracking for join lineage). Nil means the durable store cannot provide
// isolated journal views; a disabled runtime still carries a disabled
// view so concurrent traversals cannot overwrite one another's options.
func (e *WorkflowEngine) newJournalRuntime(workflow nodestore.WorkflowInterface) *journalRuntime {
	// Only the concrete store itself may provide the view. A test or
	// embedding wrapper can inherit WithJournalOptions while overriding
	// write-set behavior; using the embedded method here would discard
	// that override, so wrapped stores deliberately keep journaling off.
	if _, exact := e.DurableInboxStore.(*nodestore.EntityInboxStore); !exact {
		return nil
	}
	configurator, ok := e.DurableInboxStore.(interface {
		WithJournalOptions(JournalOptions) *nodestore.EntityInboxStore
	})
	if !ok {
		return nil
	}
	opts := e.journalOptionsFor(workflow)
	store := configurator.WithJournalOptions(opts)
	if e.travellerExecution.Load() {
		store = store.WithTravellerExecution()
	}
	runtime := &journalRuntime{engine: e, workflowID: workflow.GetID(), opts: opts, store: store}
	if opts.Enabled || store.TravellerExecution() {
		runtime.restoreParked(context.Background())
	}
	if !opts.Enabled {
		return runtime
	}
	// Bounded retention sweep, at most once per hour per engine.
	last := e.travelJournalSweepAt.Load()
	now := time.Now()
	if last == 0 || now.UnixNano()-last > int64(time.Hour) {
		if e.travelJournalSweepAt.CompareAndSwap(last, now.UnixNano()) {
			if err := store.SweepJournal(context.Background()); err != nil {
				logJournalError("retention sweep", err.Error())
			}
		}
	}
	return runtime
}

// SetTravellerExecution flips the Phase-2 authoritative-location switch.
// The engine flag defaults OFF: false keeps noderun_inbox_item entities as
// the authoritative queue rows. True makes the durable store write new
// dispatches as journal-instance traveller rows while legacy inbox rows
// written before the flip keep draining through the same claim contract
// (flag-switched hard cutover with in-flight drain, GOD ruling 2026-11-29).
// The flag only takes effect when DurableInboxStore is the entitystore-
// backed EntityInboxStore.
func (e *WorkflowEngine) SetTravellerExecution(enabled bool) {
	e.travellerExecution.Store(enabled)
	if store, exact := e.DurableInboxStore.(*nodestore.EntityInboxStore); exact && store != nil {
		store.SetTravellerExecution(enabled)
	}
}

// TravellerExecution reports the engine-level Phase-2 cutover flag.
func (e *WorkflowEngine) TravellerExecution() bool {
	return e.travellerExecution.Load()
}

// recordJournalSlice hands the assembled slice facts to the write-set.
func (e *WorkflowEngine) recordJournalSlice(writeSet sliceWriteSetController, slice *JournalSlice) error {
	if writeSet == nil || slice == nil {
		return nil
	}
	return writeSet.RecordJournalSlice(slice)
}

// journalReleased appends an autocommit released event after the slice
// claim was reopened. Failures are logged, never fatal.
func (e *WorkflowEngine) journalReleased(travel *journalRuntime, workflowID string, in nodestore.MessageInterface, nodeID, reason string) {
	if !travel.active() || in == nil || in.GetID() == "" {
		return
	}
	if err := travel.store.JournalReleased(workflowID, travellerInstanceID(in), nodeID, e.runnerID(), reason); err != nil {
		logJournalError("released event", err.Error())
	}
}
