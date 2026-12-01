package noderunner

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/dracory/nodebase"
	"github.com/dracory/nodestore"
)

// runTimerStore is the durable-store capability consumed by the timer
// service. nodestore.EntityInboxStore implements it; other inbox stores keep
// the legacy in-memory node behavior by not exposing the seam.
type runTimerStore interface {
	PutRunTimer(ctx context.Context, timer *RunTimer) error
	ListRunTimers(ctx context.Context, workflowID, nodeID, group string) ([]RunTimer, error)
	ClaimDueRunTimers(ctx context.Context, workflowID, runnerID string, now time.Time, limit int) ([]RunTimer, error)
	MaterializeRunTimer(ctx context.Context, timerID, runnerID string) (*DurableInboxItem, error)
	CancelRunTimers(ctx context.Context, workflowID, nodeID, group, key string) (int, error)
	ReleaseRunTimerClaim(ctx context.Context, timerID, runnerID string) error
}

func (e *WorkflowEngine) runTimerStore() runTimerStore {
	if e == nil || e.DurableInboxStore == nil {
		return nil
	}
	store, ok := e.DurableInboxStore.(runTimerStore)
	if !ok {
		return nil
	}
	return store
}

type runTimerOperationKind int

const (
	runTimerOperationPut runTimerOperationKind = iota + 1
	runTimerOperationCancel
)

type runTimerOperation struct {
	kind       runTimerOperationKind
	timer      RunTimer
	workflowID string
	nodeID     string
	group      string
	key        string
}

type timerExecutionContextKey struct{}

type timerExecutionContext struct {
	workflowID string
	nodeID     string
	inputID    string
}

func contextWithTimerExecution(ctx context.Context, workflowID, nodeID, inputID string) context.Context {
	return context.WithValue(ctx, timerExecutionContextKey{}, timerExecutionContext{
		workflowID: workflowID,
		nodeID:     nodeID,
		inputID:    inputID,
	})
}

func timerExecutionFromContext(ctx context.Context) (timerExecutionContext, bool) {
	if ctx == nil {
		return timerExecutionContext{}, false
	}
	execution, ok := ctx.Value(timerExecutionContextKey{}).(timerExecutionContext)
	return execution, ok && execution.workflowID != "" && execution.inputID != ""
}

func timerOperationKey(workflowID, inputID string) string {
	return workflowID + "\x00" + inputID
}

func (e *WorkflowEngine) appendTimerOperation(execution timerExecutionContext, op runTimerOperation) {
	e.runMu.Lock()
	defer e.runMu.Unlock()
	key := timerOperationKey(execution.workflowID, execution.inputID)
	e.timerOps[key] = append(e.timerOps[key], op)
}

func (e *WorkflowEngine) takeTimerOperations(workflowID, inputID string) []runTimerOperation {
	e.runMu.Lock()
	defer e.runMu.Unlock()
	key := timerOperationKey(workflowID, inputID)
	ops := append([]runTimerOperation(nil), e.timerOps[key]...)
	delete(e.timerOps, key)
	return ops
}

func (e *WorkflowEngine) peekTimerOperations(workflowID, inputID string) []runTimerOperation {
	e.runMu.Lock()
	defer e.runMu.Unlock()
	return append([]runTimerOperation(nil), e.timerOps[timerOperationKey(workflowID, inputID)]...)
}

func (e *WorkflowEngine) discardTimerOperations(workflowID, inputID string) {
	e.runMu.Lock()
	defer e.runMu.Unlock()
	delete(e.timerOps, timerOperationKey(workflowID, inputID))
}

// TimerService exposes the optional durable timer capability to executors.
// Nil means the configured inbox store has no timer substrate and nodes keep
// their in-memory compatibility behavior.
func (e *WorkflowEngine) TimerService() nodebase.TimerService {
	if e.runTimerStore() == nil {
		return nil
	}
	return engineTimerService{engine: e}
}

type engineTimerService struct {
	engine *WorkflowEngine
}

func copyRunTimerForOperation(timer *RunTimer) RunTimer {
	copyTimer := *timer
	if len(timer.State) > 0 {
		copyTimer.State = make(map[string]interface{}, len(timer.State))
		for key, value := range timer.State {
			copyTimer.State[key] = value
		}
	}
	return copyTimer
}

func (s engineTimerService) PutTimer(ctx context.Context, timer *RunTimer) error {
	if timer == nil {
		return fmt.Errorf("run timer is nil")
	}
	copyTimer := copyRunTimerForOperation(timer)
	if execution, ok := timerExecutionFromContext(ctx); ok {
		s.engine.appendTimerOperation(execution, runTimerOperation{kind: runTimerOperationPut, timer: copyTimer})
		return nil
	}
	store := s.engine.runTimerStore()
	if store == nil {
		return fmt.Errorf("durable timer store unavailable")
	}
	return store.PutRunTimer(ctx, &copyTimer)
}

func (s engineTimerService) CancelTimers(ctx context.Context, workflowID, nodeID, group, key string) error {
	if execution, ok := timerExecutionFromContext(ctx); ok {
		s.engine.appendTimerOperation(execution, runTimerOperation{
			kind:       runTimerOperationCancel,
			workflowID: workflowID,
			nodeID:     nodeID,
			group:      group,
			key:        key,
		})
		return nil
	}
	store := s.engine.runTimerStore()
	if store == nil {
		return fmt.Errorf("durable timer store unavailable")
	}
	_, err := store.CancelRunTimers(ctx, workflowID, nodeID, group, key)
	return err
}

func (s engineTimerService) ListTimers(ctx context.Context, workflowID, nodeID, group string) ([]RunTimer, error) {
	store := s.engine.runTimerStore()
	if store == nil {
		return nil, fmt.Errorf("durable timer store unavailable")
	}
	return store.ListRunTimers(ctx, workflowID, nodeID, group)
}

// FireTimers re-arms matching rows to the current time. Inside a processing
// slice those updates join the slice write-set; the workflow due scanner then
// materializes them in due/sequence order after the command commits.
func (s engineTimerService) FireTimers(ctx context.Context, workflowID, nodeID, group string, limit int) (int, error) {
	rows, err := s.ListTimers(ctx, workflowID, nodeID, group)
	if err != nil {
		return 0, err
	}
	// A flush message can itself have been parked earlier in the same slice.
	// Buffered puts are not in the store yet, so include matching candidates
	// from the executing slice while keeping store rows authoritative.
	seen := map[string]bool{}
	candidates := make([]RunTimer, 0, len(rows))
	for _, row := range rows {
		seen[row.Key] = true
		candidates = append(candidates, row)
	}
	if execution, ok := timerExecutionFromContext(ctx); ok {
		for _, op := range s.engine.peekTimerOperations(execution.workflowID, execution.inputID) {
			if op.kind != runTimerOperationPut || seen[op.timer.Key] {
				continue
			}
			if op.timer.WorkflowID == workflowID && op.timer.NodeID == nodeID && (group == "" || op.timer.Group == group) {
				seen[op.timer.Key] = true
				candidates = append(candidates, op.timer)
			}
		}
	}
	count := 0
	now := time.Now().UTC()
	for i := range candidates {
		if limit > 0 && count >= limit {
			break
		}
		if strings.HasPrefix(candidates[i].Status, "materialized|") {
			continue
		}
		row := candidates[i]
		row.DueAt = now
		row.FireToken = ""
		if err := s.PutTimer(ctx, &row); err != nil {
			return count, err
		}
		count++
	}
	return count, nil
}

// applyRunTimerOperationsDirect is the compatibility path for executions
// that have no consumed durable row (and therefore no slice write-set), or
// backends without transactional write-sets. Timer keys are deterministic,
// so a retry coalesces puts; ordering is still best-effort rather than
// exactly atomic with the rest of the slice.
func (e *WorkflowEngine) applyRunTimerOperationsDirect(ctx context.Context, ops []runTimerOperation) error {
	store := e.runTimerStore()
	if store == nil {
		return fmt.Errorf("durable timer store unavailable")
	}
	for i := range ops {
		op := ops[i]
		var err error
		switch op.kind {
		case runTimerOperationPut:
			timer := op.timer
			err = store.PutRunTimer(ctx, &timer)
		case runTimerOperationCancel:
			_, err = store.CancelRunTimers(ctx, op.workflowID, op.nodeID, op.group, op.key)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// flushRunTimerOperations appends node-requested timer mutations to the open
// write-set. It is deliberately called after fan-out and before the journal /
// ack commit, so scheduling shares the slice's atomic outcome.
func flushRunTimerOperations(writeSet sliceWriteSetController, ops []runTimerOperation) error {
	for i := range ops {
		op := ops[i]
		var err error
		switch op.kind {
		case runTimerOperationPut:
			timer := op.timer
			if writer, ok := writeSet.(interface{ PutRunTimer(*RunTimer) error }); ok {
				err = writer.PutRunTimer(&timer)
			} else {
				err = fmt.Errorf("write-set does not support durable timers")
			}
		case runTimerOperationCancel:
			if writer, ok := writeSet.(interface {
				CancelRunTimers(string, string, string, string) error
			}); ok {
				err = writer.CancelRunTimers(op.workflowID, op.nodeID, op.group, op.key)
			} else {
				err = fmt.Errorf("write-set does not support durable timers")
			}
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// completeMaterializedRunTimer appends the fire acknowledgement for the
// control row being consumed. The token is part of the control metadata, so a
// stale fire cannot delete a newer replacement for the same logical key.
func completeMaterializedRunTimer(writeSet sliceWriteSetController, input nodestore.MessageInterface) error {
	if input == nil || input.GetMetadata() == nil {
		return nil
	}
	timerID, _ := input.GetMetadata()[nodestore.TimerIDMetaKey].(string)
	fireToken, _ := input.GetMetadata()[nodestore.TimerFireTokenMetaKey].(string)
	if timerID == "" || fireToken == "" {
		return nil
	}
	writer, ok := writeSet.(interface{ CompleteRunTimer(string, string) error })
	if !ok {
		return fmt.Errorf("write-set does not support durable timer completion")
	}
	return writer.CompleteRunTimer(timerID, fireToken)
}

const runTimerScanInterval = 20 * time.Millisecond
const runTimerScanBatch = 32

// startRunTimerWorker starts the per-workflow due scanner. It is independent
// of runCtx because deployed flows without long-lived stoppers remain
// deployed after activation; StopWorkflow is the lifecycle boundary.
func (e *WorkflowEngine) startRunTimerWorker(workflowID string) {
	if workflowID == "" || e.runTimerStore() == nil {
		return
	}
	e.runMu.Lock()
	if e.timerWorkers[workflowID] != nil {
		e.runMu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	e.timerWorkers[workflowID] = cancel
	e.runMu.Unlock()
	go func() {
		ticker := time.NewTicker(runTimerScanInterval)
		defer ticker.Stop()
		e.fireDueRunTimers(workflowID)
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				e.fireDueRunTimers(workflowID)
			}
		}
	}()
}

func (e *WorkflowEngine) stopRunTimerWorker(workflowID string) {
	e.runMu.Lock()
	cancel := e.timerWorkers[workflowID]
	delete(e.timerWorkers, workflowID)
	e.runMu.Unlock()
	if cancel != nil {
		cancel()
	}
}

// fireDueRunTimers claims due rows and turns them into ordinary durable inbox
// control rows one at a time. Synchronous requeue preserves due ordering for
// same-workflow rows and avoids a burst of competing traversals after downtime.
func (e *WorkflowEngine) fireDueRunTimers(workflowID string) {
	store := e.runTimerStore()
	if store == nil || workflowID == "" {
		return
	}
	e.runMu.Lock()
	workflow := e.flows[workflowID]
	paused := e.paused[workflowID]
	runCtx := e.runCtx[workflowID]
	e.runMu.Unlock()
	if workflow == nil || paused {
		return
	}
	if runCtx == nil {
		runCtx = context.Background()
	}
	rows, err := store.ClaimDueRunTimers(context.Background(), workflowID, e.runnerID(), time.Time{}, runTimerScanBatch)
	if err != nil {
		e.EmitEvent(workflowID, "", "", "error", fmt.Sprintf("durable timer scan failed: %v", err))
		return
	}
	for i := range rows {
		item, err := store.MaterializeRunTimer(context.Background(), rows[i].ID, e.runnerID())
		if err != nil {
			_ = store.ReleaseRunTimerClaim(context.Background(), rows[i].ID, e.runnerID())
			e.EmitEvent(workflowID, rows[i].NodeID, "", "error", fmt.Sprintf("durable timer materialization failed: %v", err))
			continue
		}
		if item == nil {
			continue
		}
		e.requeueRunLocation(runCtx, workflow, *item)
	}
}
