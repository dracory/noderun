//go:build integration

package integrationtests

import (
	"context"
	"database/sql"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dracory/nodebase"
	_ "github.com/dracory/nodebase/builtin"
	noderunner "github.com/dracory/noderunner"
	"github.com/dracory/nodestore"
)

func waitForCondition(t *testing.T, timeout time.Duration, description string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", description)
}

const (
	writeSetProducerType = "integration-write-set-producer"
	writeSetSinkType     = "integration-write-set-sink"
)

type writeSetController struct {
	producerExecutions atomic.Int64
	sinkExecutions     atomic.Int64
	secondStarted      chan struct{}
	releaseSecond      chan struct{}
}

func newWriteSetController() *writeSetController {
	return &writeSetController{
		secondStarted: make(chan struct{}),
		releaseSecond: make(chan struct{}),
	}
}

type writeSetProducerNode struct {
	*nodebase.BaseNode
	controller *writeSetController
}

func (n *writeSetProducerNode) Execute(_ context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	execution := n.controller.producerExecutions.Add(1)
	if execution == 1 {
		// The exact output is replaced by Expand below. Keeping a valid output
		// here ensures the failure happens in the inbox write-set, not in user
		// node execution.
		return nodestore.NewMessage().SetID(input.GetID()).SetPayload("first"), nil
	}
	if execution == 2 {
		// Hold the retried user execution outside the write-set transaction.
		// The test can then inspect the rollback state deterministically before
		// letting the retry finish; no database lock is being held here.
		close(n.controller.secondStarted)
		<-n.controller.releaseSecond
	}
	return nodestore.NewMessage().SetID(input.GetID()).SetPayload("recovered"), nil
}

// Expand makes the first execution write two valid downstream rows in the
// same slice. The store wrapper fails the second inbox entity create during
// the transaction flush, so the first row must disappear when the slice
// transaction rolls back. Recovery emits one valid row only.
func (n *writeSetProducerNode) Expand(output nodestore.MessageInterface) []nodestore.MessageInterface {
	if n.controller.producerExecutions.Load() == 1 {
		return []nodestore.MessageInterface{
			nodestore.NewMessage().SetPayload("valid-but-must-roll-back"),
			nodestore.NewMessage().SetPayload("flush-failure-trigger"),
		}
	}
	return []nodestore.MessageInterface{output}
}

type writeSetSinkNode struct {
	*nodebase.BaseNode
	controller *writeSetController
}

func (n *writeSetSinkNode) Execute(_ context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	if input != nil {
		n.controller.sinkExecutions.Add(1)
	}
	return nil, nil
}

const (
	writeSetCrashProducerType = "integration-write-set-crash-producer"
	writeSetCrashSinkType     = "integration-write-set-crash-sink"
)

type writeSetCrashController struct {
	producerExecutions atomic.Int64
	sinkExecutions     atomic.Int64
	crashConsumed      atomic.Bool
	crashStarted       chan struct{}
	releaseCrash       chan struct{}
}

func newWriteSetCrashController() *writeSetCrashController {
	return &writeSetCrashController{
		crashStarted: make(chan struct{}),
		releaseCrash: make(chan struct{}),
	}
}

type writeSetCrashProducerNode struct {
	*nodebase.BaseNode
	controller *writeSetCrashController
}

func (n *writeSetCrashProducerNode) Execute(_ context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	n.controller.producerExecutions.Add(1)
	return nodestore.NewMessage().SetID(input.GetID()).SetPayload("recovered"), nil
}

type writeSetCrashSinkNode struct {
	*nodebase.BaseNode
	controller *writeSetCrashController
}

func (n *writeSetCrashSinkNode) Execute(_ context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	if input != nil {
		n.controller.sinkExecutions.Add(1)
	}
	return nil, nil
}

// writeSetCrashStore injects the crash at the exact post-insert/pre-ack seam.
// The embedded store still performs every normal operation; only the first
// write-set claim confirmation is intercepted.
type writeSetCrashStore struct {
	*nodestore.EntityInboxStore
	controller *writeSetCrashController
}

func (s *writeSetCrashStore) BeginInboxWriteSet(ctx context.Context) (noderunner.InboxWriteSet, error) {
	writeSet, err := s.EntityInboxStore.BeginInboxWriteSet(ctx)
	if err != nil {
		return nil, err
	}
	return &writeSetCrashTx{InboxWriteSet: writeSet, controller: s.controller}, nil
}

type writeSetCrashTx struct {
	noderunner.InboxWriteSet
	controller *writeSetCrashController
}

func (w *writeSetCrashTx) ConfirmInboxClaim(workflowID, id, runnerID string, ttl time.Duration) (bool, error) {
	confirmed, err := w.InboxWriteSet.ConfirmInboxClaim(workflowID, id, runnerID, ttl)
	if err != nil || !confirmed || !w.controller.crashConsumed.CompareAndSwap(false, true) {
		return confirmed, err
	}
	// At this point the downstream insert and claim confirmation are inside the
	// transaction but the ack delete and commit have not happened. Roll the
	// transaction back exactly as a dead database connection would, then keep
	// the engine goroutine frozen so it cannot run the local release/requeue
	// compensation. The replacement runner must therefore recover the row
	// through claim expiry, which is the crash path under test.
	_ = w.InboxWriteSet.Rollback()
	close(w.controller.crashStarted)
	<-w.controller.releaseCrash
	return false, fmt.Errorf("simulated write-set crash")
}

func writeSetCrashWorkflowDefinition(workflowID string) nodestore.WorkflowInterface {
	return nodestore.NewWorkflow(workflowID).
		SetID(workflowID).
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("seed", "inject").SetData(map[string]interface{}{"repeatType": "none"}),
			nodestore.NewNode("producer", writeSetCrashProducerType).SetData(map[string]interface{}{}),
			nodestore.NewNode("sink", writeSetCrashSinkType).SetData(map[string]interface{}{}),
		}).
		SetEdges([]nodestore.EdgeInterface{
			nodestore.NewEdge("e-crash-producer-sink", "producer", "sink"),
		})
}

func bootWriteSetCrashEngine(t *testing.T, workflowID string, store noderunner.DurableInboxStore, runnerID string, controller *writeSetCrashController) *noderunner.WorkflowEngine {
	t.Helper()
	engine := noderunner.NewWorkflowEngine()
	engine.RunnerID = runnerID
	engine.LeaseTTL = 1200 * time.Millisecond
	engine.DurableInboxStore = store
	if err := engine.RegisterNodeType(writeSetCrashProducerType, func(node nodestore.NodeInterface, _ nodebase.NodeHost) (nodebase.NodeExecutor, error) {
		return &writeSetCrashProducerNode{BaseNode: nodebase.NewBaseNode(node), controller: controller}, nil
	}); err != nil {
		t.Fatalf("register write-set crash producer: %v", err)
	}
	if err := engine.RegisterNodeType(writeSetCrashSinkType, func(node nodestore.NodeInterface, _ nodebase.NodeHost) (nodebase.NodeExecutor, error) {
		return &writeSetCrashSinkNode{BaseNode: nodebase.NewBaseNode(node), controller: controller}, nil
	}); err != nil {
		t.Fatalf("register write-set crash sink: %v", err)
	}
	if _, err := engine.DeployWorkflow(context.Background(), writeSetCrashWorkflowDefinition(workflowID), nil); err != nil {
		t.Fatalf("deploy write-set crash workflow: %v", err)
	}
	return engine
}

func writeSetWorkflowDefinition(workflowID string) nodestore.WorkflowInterface {
	return nodestore.NewWorkflow(workflowID).
		SetID(workflowID).
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("seed", "inject").SetData(map[string]interface{}{"repeatType": "none"}),
			nodestore.NewNode("producer", writeSetProducerType).SetData(map[string]interface{}{}),
			nodestore.NewNode("sink", writeSetSinkType).SetData(map[string]interface{}{}),
		}).
		SetEdges([]nodestore.EdgeInterface{
			nodestore.NewEdge("e-producer-sink", "producer", "sink"),
		})
}

func bootWriteSetEngine(t *testing.T, target *testDatabase, runnerID string, controller *writeSetController) *noderunner.WorkflowEngine {
	t.Helper()
	engine := noderunner.NewWorkflowEngine()
	engine.RunnerID = runnerID
	engine.LeaseTTL = 5 * time.Second
	engine.DurableInboxStore = target.store
	if err := engine.RegisterNodeType(writeSetProducerType, func(node nodestore.NodeInterface, _ nodebase.NodeHost) (nodebase.NodeExecutor, error) {
		return &writeSetProducerNode{BaseNode: nodebase.NewBaseNode(node), controller: controller}, nil
	}); err != nil {
		t.Fatalf("register write-set producer: %v", err)
	}
	if err := engine.RegisterNodeType(writeSetSinkType, func(node nodestore.NodeInterface, _ nodebase.NodeHost) (nodebase.NodeExecutor, error) {
		return &writeSetSinkNode{BaseNode: nodebase.NewBaseNode(node), controller: controller}, nil
	}); err != nil {
		t.Fatalf("register write-set sink: %v", err)
	}
	if _, err := engine.DeployWorkflow(context.Background(), writeSetWorkflowDefinition(target.workflow), nil); err != nil {
		t.Fatalf("deploy write-set workflow: %v", err)
	}
	return engine
}

// TestWriteSetMidSliceFailureRecovery uses the real engine and an injected
// flush-time failure on the second downstream insert. It proves the slice
// rolls back as one unit, leaves no partial downstream row, and is redelivered
// exactly once by the active runner's write-set retry. A later restart finds
// no recoverable row and therefore does not duplicate it.
func TestWriteSetMidSliceFailureRecovery(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			controller := newWriteSetController()
			target.store = nodestore.NewEntityInboxStore(newFailNthInboxCreateStore(target.entityStore, 2, 1), target.sqlDB, target.dialect)
			source := &noderunner.DurableInboxItem{
				WorkflowID: target.workflow,
				NodeID:     "producer",
				Payload:    nodestore.NewMessage().SetID(kind + "-write-set-source").SetPayload("source"),
				EnqueuedAt: time.Now().UTC(),
			}
			if err := target.store.SaveInboxItem(source); err != nil {
				t.Fatalf("seed source row: %v", err)
			}

			first := bootWriteSetEngine(t, target, "writeset-crash-runner", controller)
			waitForCondition(t, 15*time.Second, "rolled-back source retry to start", func() bool {
				select {
				case <-controller.secondStarted:
					return true
				default:
					return false
				}
			})

			// The first slice inserted one valid downstream row and then failed
			// on the unmarshalable sibling. With the retry paused in user code
			// (outside the transaction), the database must contain no partial
			// downstream row — only the source row, now claimed by the retrier.
			rows, err := loadInboxRowStates(target, "")
			if err != nil {
				t.Fatalf("load rows after rollback: %v", err)
			}
			if len(rows) != 1 || rows[0].NodeID != "producer" || rows[0].Status != "claimed" || rows[0].ClaimedBy == "" {
				t.Fatalf("rollback left wrong rows while retry was paused (want one claimed producer row and no partial downstream row): %+v", rows)
			}

			close(controller.releaseSecond)
			remaining, err := waitForInboxRowCount(target, 0, 20*time.Second)
			if err != nil {
				rowsAfter, rowsErr := loadInboxRowStates(target, "")
				t.Logf("retry failure state: rows=%+v rowsErr=%v producerAttempts=%d sinkDeliveries=%d", rowsAfter, rowsErr, controller.producerExecutions.Load(), controller.sinkExecutions.Load())
				t.Fatalf("in-process write-set retry failed: %v", err)
			}
			if err := first.StopWorkflow(target.workflow); err != nil {
				t.Fatalf("stop first write-set engine: %v", err)
			}
			if remaining != 0 {
				t.Fatalf("inbox rows remaining after retry: %d", remaining)
			}

			// A restart after the committed retry must find no recoverable row
			// and therefore must not reprocess the message again.
			second := bootWriteSetEngine(t, target, "writeset-recovery-runner", controller)
			time.Sleep(300 * time.Millisecond)
			if err := second.StopWorkflow(target.workflow); err != nil {
				t.Fatalf("stop recovery write-set engine: %v", err)
			}
			if got := controller.producerExecutions.Load(); got != 2 {
				t.Fatalf("producer executions = %d, want exactly the rolled-back attempt plus one redelivery", got)
			}
			if got := controller.sinkExecutions.Load(); got != 1 {
				t.Fatalf("sink executions = %d, want exactly one committed downstream delivery", got)
			}
			t.Logf("write-set recovery %s: rollback committed no partial downstream row, active retry redelivered once, restart added no duplicate, rows=0 producerAttempts=2 sinkDeliveries=1", kind)
		})
	}
}

type claimState struct {
	Status         string
	ClaimedBy      string
	ClaimedAt      string
	ClaimExpiresAt string
}

func readClaimState(target *testDatabase, sequence int64) (claimState, error) {
	rows, err := loadInboxRowStates(target, "")
	if err != nil {
		return claimState{}, err
	}
	for _, row := range rows {
		if row.Sequence != sequence {
			continue
		}
		attrs, err := entityAttributesMap(target, row.ID)
		if err != nil {
			return claimState{}, err
		}
		status, claimedBy, claimedAt, expires := parseIntegrationInboxClaim(attrs["status"])
		return claimState{
			Status:         status,
			ClaimedBy:      claimedBy,
			ClaimedAt:      claimedAt,
			ClaimExpiresAt: expires,
		}, nil
	}
	return claimState{}, sql.ErrNoRows
}

// TestWriteSetCrashBeforeAckRecovery injects a crash after the downstream
// insert and claim confirmation but before the ack delete/commit. The frozen
// goroutine cannot run local compensation, so the replacement runner proves the
// actual lease-expiry recovery path rather than immediate in-process retry.
func TestWriteSetCrashBeforeAckRecovery(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			controller := newWriteSetCrashController()
			source := &noderunner.DurableInboxItem{
				WorkflowID: target.workflow,
				NodeID:     "producer",
				Payload:    nodestore.NewMessage().SetID(kind + "-write-set-crash-source").SetPayload("source"),
				EnqueuedAt: time.Now().UTC(),
			}
			if err := target.store.SaveInboxItem(source); err != nil {
				t.Fatalf("seed crash source row: %v", err)
			}

			crashStore := &writeSetCrashStore{EntityInboxStore: target.store, controller: controller}
			first := bootWriteSetCrashEngine(t, target.workflow, crashStore, "writeset-crashed-runner", controller)
			waitForCondition(t, 15*time.Second, "injected pre-ack write-set crash", func() bool {
				select {
				case <-controller.crashStarted:
					return true
				default:
					return false
				}
			})

			rows, err := loadInboxRowStates(target, "")
			if err != nil {
				t.Fatalf("load rows at injected crash: %v", err)
			}
			if len(rows) != 1 || rows[0].NodeID != "producer" || rows[0].Status != "claimed" || rows[0].ClaimedBy != "writeset-crashed-runner" {
				t.Fatalf("pre-ack crash left wrong rows (want only the claimed source; no partial downstream row): %+v", rows)
			}

			// Stop the crashed engine object, then wait out the short claim and
			// workflow leases before booting the replacement runner. The frozen
			// traversal cannot release its row compensation, so expiry is the
			// recovery mechanism being exercised.
			_ = first.StopWorkflow(target.workflow)
			time.Sleep(2300 * time.Millisecond)

			second := bootWriteSetCrashEngine(t, target.workflow, target.store, "writeset-crash-recovery-runner", controller)
			remaining, err := waitForInboxRowCount(target, 0, 20*time.Second)
			if err != nil {
				t.Fatalf("crash recovery drain failed: %v", err)
			}
			if err := second.StopWorkflow(target.workflow); err != nil {
				t.Fatalf("stop crash recovery engine: %v", err)
			}
			close(controller.releaseCrash)
			if remaining != 0 {
				t.Fatalf("inbox rows remaining after crash recovery: %d", remaining)
			}
			if got := controller.producerExecutions.Load(); got != 2 {
				t.Fatalf("producer executions after crash recovery = %d, want crashed attempt plus one redelivery", got)
			}
			if got := controller.sinkExecutions.Load(); got != 1 {
				t.Fatalf("sink executions after crash recovery = %d, want exactly one committed downstream delivery", got)
			}
			t.Logf("write-set crash recovery %s: pre-ack crash left one claimed source and no partial downstream row; replacement redelivered once, rows=0 producerAttempts=2 sinkDeliveries=1", kind)
		})
	}
}

// TestWriteSetRollbackRestoresClaimUpdate isolates the claim-confirmation
// write inside the transaction: a downstream write failure after confirmation
// rolls the confirmation back byte-for-byte, then the owner-constrained
// release compensation reopens the row immediately instead of stranding it
// behind the claim TTL.
func TestWriteSetRollbackRestoresClaimUpdate(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			item := &noderunner.DurableInboxItem{
				WorkflowID: target.workflow,
				NodeID:     "source",
				Payload:    nodestore.NewMessage().SetID(kind + "-claim-rollback").SetPayload("source"),
				EnqueuedAt: time.Now().UTC(),
			}
			if err := target.store.SaveInboxItem(item); err != nil {
				t.Fatalf("seed source row: %v", err)
			}
			claimed, err := target.store.ClaimInboxItem(target.workflow, item.ID, "runner-a", time.Hour)
			if err != nil || !claimed {
				t.Fatalf("initial claim: claimed=%v err=%v", claimed, err)
			}
			before, err := readClaimState(target, item.Sequence)
			if err != nil {
				t.Fatalf("read claim before write-set: %v", err)
			}
			// Claim timestamps have one-second resolution; cross a second so a
			// committed confirmation would observably differ from the original.
			time.Sleep(1100 * time.Millisecond)

			writeSet, err := target.store.BeginInboxWriteSet(context.Background())
			if err != nil {
				t.Fatalf("begin write-set: %v", err)
			}
			confirmed, err := writeSet.ConfirmInboxClaim(target.workflow, item.ID, "runner-a", 2*time.Hour)
			if err != nil || !confirmed {
				t.Fatalf("confirm claim in write-set: confirmed=%v err=%v", confirmed, err)
			}
			mid, err := readClaimState(target, item.Sequence)
			if err == nil && mid != before {
				// Reading outside the transaction must NOT observe the renewal.
				t.Fatalf("uncommitted claim confirmation leaked outside transaction: before=%+v mid=%+v", before, mid)
			}
			// Buffer two valid rows with the same preassigned durable ID. Both
			// buffer successfully; the duplicate key fails only during Commit,
			// after the first downstream row has already been inserted inside
			// the transaction. That is the flush-time rollback path under test.
			for i := 0; i < 2; i++ {
				if err := writeSet.SaveInboxItem(&noderunner.DurableInboxItem{
					WorkflowID: target.workflow,
					ID:         "duplicate-downstream-row",
					NodeID:     fmt.Sprintf("downstream-%d", i),
					Payload:    nodestore.NewMessage().SetID(fmt.Sprintf("duplicate-payload-%d", i)).SetPayload(i),
					EnqueuedAt: time.Now().UTC(),
				}); err != nil {
					t.Fatalf("buffer duplicate downstream %d: %v", i, err)
				}
			}
			if err := writeSet.Commit(); err == nil {
				t.Fatal("duplicate downstream write unexpectedly committed")
			}
			after, err := readClaimState(target, item.Sequence)
			if err != nil {
				t.Fatalf("read claim after rollback: %v", err)
			}
			if after != before {
				t.Fatalf("claim update was not rolled back: before=%+v after=%+v", before, after)
			}
			rows, err := loadInboxRowStates(target, "")
			if err != nil {
				t.Fatalf("load rows after rollback: %v", err)
			}
			if len(rows) != 1 || rows[0].ID != item.ID {
				t.Fatalf("flush-time rollback left downstream rows behind: %+v", rows)
			}

			if err := target.store.ReleaseInboxClaim(target.workflow, item.ID, "runner-a"); err != nil {
				t.Fatalf("release rollback compensation: %v", err)
			}
			released, err := readClaimState(target, item.Sequence)
			if err != nil {
				t.Fatalf("read released claim: %v", err)
			}
			if released.Status != "pending" || released.ClaimedBy != "" {
				t.Fatalf("release compensation did not reopen the row: %+v", released)
			}
			claimed, err = target.store.ClaimInboxItem(target.workflow, item.ID, "runner-b", time.Minute)
			if err != nil || !claimed {
				t.Fatalf("runner-b immediate reclaim after release: claimed=%v err=%v", claimed, err)
			}
			t.Logf("write-set rollback %s: confirmation rolled back byte-for-byte; release reopened seq=%d immediately", kind, item.Sequence)
		})
	}
}

func TestWriteSetAtomicCommitShape(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			item := &noderunner.DurableInboxItem{
				WorkflowID: target.workflow,
				NodeID:     "source",
				Payload:    nodestore.NewMessage().SetID(kind + "-commit-shape").SetPayload("source"),
				EnqueuedAt: time.Now().UTC(),
			}
			if err := target.store.SaveInboxItem(item); err != nil {
				t.Fatalf("seed source row: %v", err)
			}
			claimed, err := target.store.ClaimInboxItem(target.workflow, item.ID, "runner-a", time.Minute)
			if err != nil || !claimed {
				t.Fatalf("initial claim: claimed=%v err=%v", claimed, err)
			}
			writeSet, err := target.store.BeginInboxWriteSet(context.Background())
			if err != nil {
				t.Fatalf("begin write-set: %v", err)
			}
			for i := 0; i < 2; i++ {
				if err := writeSet.SaveInboxItem(&noderunner.DurableInboxItem{
					WorkflowID: target.workflow,
					NodeID:     fmt.Sprintf("downstream-%d", i),
					Payload:    nodestore.NewMessage().SetID(fmt.Sprintf("%s-downstream-%d", kind, i)).SetPayload(i),
					EnqueuedAt: time.Now().UTC(),
				}); err != nil {
					t.Fatalf("save downstream %d: %v", i, err)
				}
			}
			confirmed, err := writeSet.ConfirmInboxClaim(target.workflow, item.ID, "runner-a", time.Minute)
			if err != nil || !confirmed {
				t.Fatalf("confirm claim: confirmed=%v err=%v", confirmed, err)
			}
			if err := writeSet.DeleteInboxItem(target.workflow, item.ID); err != nil {
				t.Fatalf("ack source: %v", err)
			}
			if err := writeSet.Commit(); err != nil {
				t.Fatalf("commit write-set: %v", err)
			}
			rows, err := loadInboxRowStates(target, "")
			if err != nil {
				t.Fatalf("load rows after commit: %v", err)
			}
			if len(rows) != 2 {
				t.Fatalf("rows after atomic commit = %d, want 2 downstream rows and no source", len(rows))
			}
			for _, row := range rows {
				if row.NodeID != "downstream-0" && row.NodeID != "downstream-1" {
					t.Fatalf("unexpected surviving row: %+v", row)
				}
				if row.Status != "pending" || row.ClaimedBy != "" {
					t.Fatalf("downstream row is not a clean pending row: %+v", row)
				}
			}
		})
	}
}

// TestWriteSetPipelinedNextClaim proves the steady-state commit shape behind
// the engine optimization: the next row's CAS claim is part of the previous
// slice's transaction. It commits before user code for that next row starts,
// so the lock is held only for the short write-set, never across execution.
func TestWriteSetPipelinedNextClaim(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			source := &noderunner.DurableInboxItem{
				WorkflowID: target.workflow,
				NodeID:     "source",
				Payload:    nodestore.NewMessage().SetID(kind + "-pipeline-source").SetPayload("source"),
				EnqueuedAt: time.Now().UTC(),
			}
			if err := target.store.SaveInboxItem(source); err != nil {
				t.Fatalf("seed source: %v", err)
			}
			claimed, err := target.store.ClaimInboxItem(target.workflow, source.ID, "runner-a", time.Minute)
			if err != nil || !claimed {
				t.Fatalf("claim source: claimed=%v err=%v", claimed, err)
			}
			writeSet, err := target.store.BeginInboxWriteSet(context.Background())
			if err != nil {
				t.Fatalf("begin write-set: %v", err)
			}
			next := &noderunner.DurableInboxItem{
				WorkflowID: target.workflow,
				NodeID:     "next",
				Payload:    nodestore.NewMessage().SetID(kind + "-pipeline-next").SetPayload("next"),
				EnqueuedAt: time.Now().UTC(),
			}
			if err := writeSet.SaveInboxItem(next); err != nil {
				t.Fatalf("insert next row: %v", err)
			}
			preclaimed, err := writeSet.ClaimInboxItem(target.workflow, next.ID, "runner-a", time.Minute)
			if err != nil || !preclaimed {
				t.Fatalf("pipeline next claim: preclaimed=%v err=%v", preclaimed, err)
			}
			confirmed, err := writeSet.ConfirmInboxClaim(target.workflow, source.ID, "runner-a", time.Minute)
			if err != nil || !confirmed {
				t.Fatalf("confirm source claim: confirmed=%v err=%v", confirmed, err)
			}
			if err := writeSet.DeleteInboxItem(target.workflow, source.ID); err != nil {
				t.Fatalf("ack source: %v", err)
			}
			if err := writeSet.Commit(); err != nil {
				t.Fatalf("commit pipelined write-set: %v", err)
			}

			rows, err := loadInboxRowStates(target, "")
			if err != nil {
				t.Fatalf("load rows after pipelined commit: %v", err)
			}
			if len(rows) != 1 || rows[0].Sequence != next.Sequence {
				t.Fatalf("wrong rows after pipelined commit: %+v", rows)
			}
			if rows[0].Status != "claimed" || rows[0].ClaimedBy != "runner-a" {
				t.Fatalf("next row was not committed as runner-a's claim: %+v", rows[0])
			}
			// The owner may re-claim without another ownership race; this is the
			// safe fallback used if a commit response is ambiguous and the memory
			// preclaim marker is cleared.
			claimed, err = target.store.ClaimInboxItem(target.workflow, next.ID, "runner-a", time.Minute)
			if err != nil || !claimed {
				t.Fatalf("owner re-claim of pipelined row: claimed=%v err=%v", claimed, err)
			}
		})
	}
}
