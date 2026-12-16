package noderunner

import (
	"context"
	"fmt"

	"github.com/dracory/nodestore"
)

// Run-location operator seam (Phase 3). nodestore owns the atomic durable
// transition (hold/release/retry/delete/move on both legacy inbox rows and
// traveller journal-instance rows); this file is the noderunner side: it
// exposes the store contract to the engine and reconciles the engine's
// live, traversal-local inbox memory with the durable outcome — a release,
// retry, or move produces a fresh 'pending' row that only starts flowing
// once some runner admits it, while a durable-only op (hold/delete) needs
// no memory work at all.

// runLocationStore is the optional DurableInboxStore extension behind the
// operator seam. nodestore.EntityInboxStore implements it; stores without
// the extension simply report the seam unavailable.
type runLocationStore interface {
	RunLocation(ctx context.Context, workflowID, itemID string) (*RunLocationView, error)
	RunLocations(ctx context.Context, workflowID string) ([]RunLocationView, error)
	RunLocationItem(ctx context.Context, workflowID, itemID string) (*RunLocationView, *DurableInboxItem, error)
	ApplyRunLocationOperation(ctx context.Context, req RunLocationOperationRequest) (*RunLocationView, error)
}

func (e *WorkflowEngine) runLocationStore() (runLocationStore, error) {
	if e.DurableInboxStore == nil {
		return nil, fmt.Errorf("run locations require a durable inbox store")
	}
	store, ok := e.DurableInboxStore.(runLocationStore)
	if !ok {
		return nil, fmt.Errorf("durable inbox store does not support run locations")
	}
	return store, nil
}

// RunLocations lists the operator queue projection for one workflow:
// active, held, failed, and parked durable locations in FIFO order with
// hash/size-only payload metadata and per-row eligible actions.
func (e *WorkflowEngine) RunLocations(ctx context.Context, workflowID string) ([]RunLocationView, error) {
	store, err := e.runLocationStore()
	if err != nil {
		return nil, err
	}
	return store.RunLocations(ctx, workflowID)
}

// RunLocation returns one durable queue location by row/instance ID, or
// nil when the ID is unknown or belongs to another workflow.
func (e *WorkflowEngine) RunLocation(ctx context.Context, workflowID, itemID string) (*RunLocationView, error) {
	store, err := e.runLocationStore()
	if err != nil {
		return nil, err
	}
	return store.RunLocation(ctx, workflowID, itemID)
}

// ApplyRunLocationOperation performs one operator mutation on a durable
// queue location, then reconciles the engine's live memory: a released,
// retried, or moved row is admitted into a traversal when the workflow is
// running, tracked for resume drain when paused, or left persisted for
// the next deploy's survivor pass when stopped. Hold and delete are
// durable-only outcomes — a row held mid-claim fails the in-flight
// slice's claim confirmation at commit time and is dropped back to the
// durable state, never silently lost.
func (e *WorkflowEngine) ApplyRunLocationOperation(ctx context.Context, req RunLocationOperationRequest) (*RunLocationView, error) {
	store, err := e.runLocationStore()
	if err != nil {
		return nil, err
	}

	e.runMu.Lock()
	// A deployed workflow is signaled by its registered flow, not by
	// e.running: flows without long-lived stoppers complete activation
	// and leave the running map while staying deployed and traversable.
	workflow := e.flows[req.WorkflowID]
	paused := e.paused[req.WorkflowID]
	runCtx := e.runCtx[req.WorkflowID]
	e.runMu.Unlock()

	// Engine-side validation the store cannot do: move targets a node
	// that exists in the running definition. Moving to a disabled node
	// is allowed — the row persists and stays undelivered until the node
	// is re-enabled (disabled nodes keep stop/drop semantics; the move
	// simply parks the location there).
	if req.Operation == RunLocationOperationMove && workflow != nil {
		if _, ok := e.LookupNode(req.WorkflowID, req.TargetNodeID); !ok {
			return nil, fmt.Errorf("move target node %q not found in workflow %q", req.TargetNodeID, req.WorkflowID)
		}
	}

	// Operator mutations must honor the workflow's journal configuration:
	// timer-row deletion terminally resolves the held journal instance, and
	// that resolution is a no-op on the raw store because its journal writer
	// is option-gated. Route through the same isolated per-workflow view the
	// traversal write-sets use; the view shares the underlying entitystore,
	// so only journal behavior differs.
	if exact, ok := store.(*nodestore.EntityInboxStore); ok && exact != nil {
		viewStore := exact.WithJournalOptions(e.journalOptionsFor(workflow))
		if e.travellerExecution.Load() {
			viewStore = viewStore.WithTravellerExecution()
		}
		store = viewStore
	}

	view, err := store.ApplyRunLocationOperation(ctx, req)
	if err != nil {
		return nil, err
	}
	e.notifyRunLocationChanged(req.WorkflowID)
	if view != nil {
		e.EmitEvent(req.WorkflowID, view.NodeID, "", "info",
			fmt.Sprintf("operator %s on %s location %s (operator %s)", req.Operation, view.Kind, view.ID, req.Operator))
	}

	// Timer release does not admit the stored payload directly: the due
	// scanner must materialize it as a control row so timer completion shares
	// the control slice write-set. Delete is durable-only.
	if view != nil && view.Kind == RunLocationKindTimer {
		if req.Operation == RunLocationOperationRelease && workflow != nil && !paused {
			go e.fireDueRunTimers(req.WorkflowID)
		}
		return view, nil
	}

	// Only a queued/pending outcome needs live-memory reconciliation.
	if view == nil || view.Status != runLocationStatusPending {
		return view, nil
	}
	if workflow == nil {
		return view, nil
	}
	if paused {
		// Pause gates admission: the durable row is the backlog. Track
		// its ID so resume drains exactly this row rather than relying
		// on a survivor pass that may also grab live-owned claims.
		e.runMu.Lock()
		if e.pausedRowIDs[req.WorkflowID] == nil {
			e.pausedRowIDs[req.WorkflowID] = map[string]bool{}
		}
		e.pausedRowIDs[req.WorkflowID][view.ID] = true
		e.runMu.Unlock()
		return view, nil
	}
	if runCtx == nil {
		runCtx = context.Background()
	}
	_, row, err := store.RunLocationItem(ctx, req.WorkflowID, req.ItemID)
	if err != nil {
		return view, fmt.Errorf("run location delivered but reload failed: %w", err)
	}
	if row == nil || row.Payload == nil {
		return view, fmt.Errorf("run location %s has no delivery envelope", req.ItemID)
	}
	go e.requeueRunLocation(runCtx, workflow, *row)
	return view, nil
}

// runLocationStatusPending mirrors the store's unexported pending queue
// status: the only durable outcome that needs live-memory admission.
const runLocationStatusPending = "pending"

// requeueRunLocation admits one operator-freed durable row into a fresh
// traversal. It mirrors requeueDurable's delivery rules — queue,
// checkpoint, disabled, and auto problem-queue targets are skipped
// because their owners adopt rows on their own — but delivers a single
// already-applied row rather than a restart survivor snapshot.
func (e *WorkflowEngine) requeueRunLocation(ctx context.Context, workflow nodestore.WorkflowInterface, row DurableInboxItem) {
	byID := make(map[string]nodestore.NodeInterface, len(workflow.GetNodes()))
	for _, n := range workflow.GetNodes() {
		byID[n.GetID()] = n
	}
	e.traverse(ctx, workflow.GetID(), workflow, func(inboxes *inbox, _ map[string][]nodestore.EdgeInterface, _ func(string, nodestore.MessageInterface) error) {
		if n, ok := byID[row.NodeID]; ok {
			if n.GetType() == "queue" || n.GetType() == "checkpoint" || nodeDisabled(workflow, n) {
				return
			}
		}
		if row.NodeID == ProblemQueueAutoNodeID {
			return
		}
		item := InboxItem{NodeID: row.NodeID, Payload: row.Payload, Sequence: row.Sequence}
		if admitter, ok := inboxes.backend.(storedItemAdmitter); ok {
			admitter.AdmitStored(item, row.ID)
			return
		}
		if err := inboxes.backend.Enqueue(item); err != nil {
			e.EmitEvent(workflow.GetID(), row.NodeID, "", "error", fmt.Sprintf("run location delivery failed: %v", err))
			return
		}
		_ = e.DurableInboxStore.DeleteInboxItem(workflow.GetID(), row.ID)
	}, nil)
}
