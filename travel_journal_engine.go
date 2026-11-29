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

// newJournalRuntime installs the resolved options on the store and
// returns the per-traversal journal state (parked-input tracking for
// join lineage). Nil means no journal writes this traversal.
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
// claim was reopened. Failures are logged, never fatal.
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
