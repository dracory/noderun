package noderunner_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/dracory/nodebase/builtin"
	. "github.com/dracory/noderunner"
	"github.com/dracory/nodestore"
	_ "modernc.org/sqlite"
)

func coordinationWaitData(timeoutSeconds interface{}) map[string]interface{} {
	return map[string]interface{}{
		"signal":         "job-42",
		"targetCount":    "2",
		"timeoutSeconds": timeoutSeconds,
		"mergeMode":      "wait-wins",
		"pollIntervalMs": 20,
	}
}

func coordinationFlow(id string, timeoutSeconds interface{}) nodestore.WorkflowInterface {
	return nodestore.NewWorkflow(id).SetID(id).SetNodes([]nodestore.NodeInterface{
		nodestore.NewNode("injWait", "junction").SetData(map[string]interface{}{}),
		nodestore.NewNode("injNotify", "junction").SetData(map[string]interface{}{}),
		nodestore.NewNode("wait", "wait").SetData(coordinationWaitData(timeoutSeconds)),
		nodestore.NewNode("notify", "notify").SetData(map[string]interface{}{
			"signal": "job-42", "cacheKeys": "worker", "signalTTLSeconds": 0,
		}),
		nodestore.NewNode("dbg", "debug").SetData(map[string]interface{}{}),
		nodestore.NewNode("dbgExpired", "debug").SetData(map[string]interface{}{}),
	}).SetEdges([]nodestore.EdgeInterface{
		nodestore.NewEdge("e1", "injWait", "wait"),
		nodestore.NewEdge("e2", "wait", "dbg"),
		nodestore.NewEdge("e3", "wait", "dbgExpired").SetSourceKey("output_2"),
		nodestore.NewEdge("e4", "injNotify", "notify"),
	})
}

func coordinationNotifyOnlyFlow(id string) nodestore.WorkflowInterface {
	return nodestore.NewWorkflow(id).SetID(id).SetNodes([]nodestore.NodeInterface{
		nodestore.NewNode("injNotify", "junction").SetData(map[string]interface{}{}),
		nodestore.NewNode("notify", "notify").SetData(map[string]interface{}{
			"signal": "job-42", "cacheKeys": "worker", "signalTTLSeconds": 0,
		}),
	}).SetEdges([]nodestore.EdgeInterface{
		nodestore.NewEdge("e1", "injNotify", "notify"),
	})
}

func coordinationWaitOnlyFlow(id string) nodestore.WorkflowInterface {
	return nodestore.NewWorkflow(id).SetID(id).SetNodes([]nodestore.NodeInterface{
		nodestore.NewNode("injWait", "junction").SetData(map[string]interface{}{}),
		nodestore.NewNode("wait", "wait").SetData(coordinationWaitData(0)),
		nodestore.NewNode("dbg", "debug").SetData(map[string]interface{}{}),
	}).SetEdges([]nodestore.EdgeInterface{
		nodestore.NewEdge("e1", "injWait", "wait"),
		nodestore.NewEdge("e2", "wait", "dbg"),
	})
}

func configureCoordinationEngine(t *testing.T, engine *WorkflowEngine, db *sql.DB, store *nodestore.EntityCoordinationStore) {
	t.Helper()
	engine.CoordinationStore = store
	inbox, err := nodestore.NewEntityInboxStoreFromDB(db)
	if err != nil {
		t.Fatalf("NewEntityInboxStoreFromDB: %v", err)
	}
	engine.DurableInboxStore = inbox
}

func injectCoordinationMessage(t *testing.T, engine *WorkflowEngine, workflowID, nodeID string, msg nodestore.MessageInterface) {
	t.Helper()
	msgID, _, err := engine.InjectMessage(workflowID, nodeID, msg)
	if err != nil {
		t.Fatalf("inject into %s failed: %v", nodeID, err)
	}
	engine.DiscardPending(msgID)
}

func injectText(t *testing.T, engine *WorkflowEngine, workflowID, nodeID, text string) {
	t.Helper()
	injectCoordinationMessage(t, engine, workflowID, nodeID, nodestore.NewMessage().SetPayload(text))
}

func injectNotify(t *testing.T, engine *WorkflowEngine, workflowID, worker string) {
	t.Helper()
	injectCoordinationMessage(t, engine, workflowID, "injNotify", nodestore.NewMessage().SetPayload("done").SetMetadata(map[string]interface{}{"worker": worker}))
}

func debugNodeValues(engine *WorkflowEngine, workflowID, nodeID string) []string {
	_, _, events, _ := engine.GetWorkflowSnapshot(workflowID, 0)
	var out []string
	for _, ev := range events {
		if ev.NodeID == nodeID && ev.Level == "debug" {
			out = append(out, ev.Message)
		}
	}
	return out
}

func waitForSignalCount(t *testing.T, store *nodestore.EntityCoordinationStore, key string, want int64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if signal, ok, _ := store.Signal(context.Background(), key); ok && signal.Count == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	signal, ok, _ := store.Signal(context.Background(), key)
	t.Fatalf("signal %q did not reach count %d: %+v ok=%v", key, want, signal, ok)
}

func waitForWaiterCount(t *testing.T, store *nodestore.EntityCoordinationStore, workflowID, nodeID string, want int, timeout time.Duration) []nodestore.CoordinationWaiter {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		waiters, err := store.Waiters(context.Background(), workflowID, nodeID)
		if err == nil && len(waiters) == want {
			return waiters
		}
		time.Sleep(10 * time.Millisecond)
	}
	waiters, err := store.Waiters(context.Background(), workflowID, nodeID)
	t.Fatalf("waiters for %s/%s did not reach count %d: %+v err=%v", workflowID, nodeID, want, waiters, err)
	return nil
}

func waitForSignalRemoved(t *testing.T, store *nodestore.EntityCoordinationStore, key string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if _, ok, err := store.Signal(context.Background(), key); err == nil && !ok {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	signal, ok, err := store.Signal(context.Background(), key)
	t.Fatalf("signal %q was not removed after target-sized consumption: %+v ok=%v err=%v", key, signal, ok, err)
}

func waitForDurableInboxEmpty(t *testing.T, store DurableInboxStore, workflowID string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		rows, err := store.LoadInbox(workflowID)
		if err == nil && len(rows) == 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	rows, err := store.LoadInbox(workflowID)
	t.Fatalf("durable inbox for %s did not drain: %+v err=%v", workflowID, rows, err)
}

func waitForDebugNodeValues(engine *WorkflowEngine, workflowID, nodeID string, n int, timeout time.Duration) []string {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if got := debugNodeValues(engine, workflowID, nodeID); len(got) >= n {
			return got
		}
		time.Sleep(10 * time.Millisecond)
	}
	return debugNodeValues(engine, workflowID, nodeID)
}

func TestWaitNotifyFlowReleasesOnlyAtTargetCount(t *testing.T) {
	store, db := entityCoordinationTestStore(t, true)
	workflow := coordinationFlow("wf-wait-notify", 0)
	engine := NewWorkflowEngine()
	configureCoordinationEngine(t, engine, db, store)
	if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("deploy failed: %v", err)
	}
	t.Cleanup(func() { _ = engine.StopWorkflow(workflow.GetID()) })

	injectText(t, engine, workflow.GetID(), "injWait", "parked")
	waiters := waitForWaiterCount(t, store, workflow.GetID(), "wait", 1, 2*time.Second)
	if len(waiters) != 1 {
		t.Fatalf("message was not durably parked: %+v", waiters)
	}
	waitForDurableInboxEmpty(t, engine.DurableInboxStore, workflow.GetID(), 2*time.Second)

	injectNotify(t, engine, workflow.GetID(), "alpha")
	waitForSignalCount(t, store, "job-42", 1, 10*time.Second)
	if got := debugNodeValues(engine, workflow.GetID(), "dbg"); len(got) != 0 {
		t.Fatalf("first notify below target must not release, got %v", got)
	}
	signal, ok, err := store.Signal(context.Background(), "job-42")
	if err != nil || !ok || signal.Count != 1 {
		t.Fatalf("first signal count = %+v ok=%v err=%v, want 1", signal, ok, err)
	}

	injectNotify(t, engine, workflow.GetID(), "beta")
	got := waitForDebugNodeValues(engine, workflow.GetID(), "dbg", 1, 2*time.Second)
	if len(got) != 1 || got[0] != "parked" {
		t.Fatalf("released payload wrong: %v", got)
	}
	waitForSignalRemoved(t, store, "job-42", 2*time.Second)
	waiters = waitForWaiterCount(t, store, workflow.GetID(), "wait", 0, 2*time.Second)
	if len(waiters) != 0 {
		t.Fatalf("released waiter still parked: %+v", waiters)
	}
}

func TestWaitExpirationRoutesDistinctOutput(t *testing.T) {
	store, db := entityCoordinationTestStore(t, true)
	workflow := coordinationFlow("wf-wait-expiry", 1)
	engine := NewWorkflowEngine()
	configureCoordinationEngine(t, engine, db, store)
	if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("deploy failed: %v", err)
	}
	t.Cleanup(func() { _ = engine.StopWorkflow(workflow.GetID()) })

	injectText(t, engine, workflow.GetID(), "injWait", "expires")
	got := waitForDebugNodeValues(engine, workflow.GetID(), "dbgExpired", 1, 3*time.Second)
	if len(got) != 1 || got[0] != "expires" {
		t.Fatalf("expired payload wrong: %v", got)
	}
	if got := debugNodeValues(engine, workflow.GetID(), "dbg"); len(got) != 0 {
		t.Fatalf("expired message must not emit on success output: %v", got)
	}
}

func openCoordinationTestDB(t *testing.T, path string) (*sql.DB, *nodestore.EntityCoordinationStore) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path)+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	stores, err := nodestore.NewRunStoresFromDB(db)
	if err != nil {
		_ = db.Close()
		t.Fatalf("NewRunStoresFromDB: %v", err)
	}
	return db, stores.Coordination
}

func TestWaitNotifyRestartPreservesWaiterAndSignalCount(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "restart-coordination.db")
	workflow := coordinationFlow("wf-wait-restart", 0)

	db1, store1 := openCoordinationTestDB(t, dbPath)
	engine1 := NewWorkflowEngine()
	configureCoordinationEngine(t, engine1, db1, store1)
	if _, err := engine1.DeployWorkflow(ctx, workflow, nil); err != nil {
		t.Fatalf("first deploy failed: %v", err)
	}
	injectText(t, engine1, workflow.GetID(), "injWait", "restart-safe")
	waiters := waitForWaiterCount(t, store1, workflow.GetID(), "wait", 1, 2*time.Second)
	waitForDurableInboxEmpty(t, engine1.DurableInboxStore, workflow.GetID(), 2*time.Second)
	injectNotify(t, engine1, workflow.GetID(), "before-restart")
	waitForSignalCount(t, store1, "job-42", 1, 10*time.Second)
	signal, ok, err := store1.Signal(ctx, "job-42")
	if err != nil || !ok || signal.Count != 1 {
		t.Fatalf("pre-restart signal = %+v ok=%v err=%v", signal, ok, err)
	}
	if len(waiters) != 1 {
		t.Fatalf("pre-restart waiters = %+v", waiters)
	}
	if err := engine1.StopWorkflow(workflow.GetID()); err != nil {
		t.Fatalf("stop first engine: %v", err)
	}
	if err := db1.Close(); err != nil {
		t.Fatalf("close first db: %v", err)
	}

	db2, store2 := openCoordinationTestDB(t, dbPath)
	defer func() { _ = db2.Close() }()
	engine2 := NewWorkflowEngine()
	configureCoordinationEngine(t, engine2, db2, store2)
	if _, err := engine2.DeployWorkflow(ctx, workflow, nil); err != nil {
		t.Fatalf("restart deploy failed: %v", err)
	}
	t.Cleanup(func() { _ = engine2.StopWorkflow(workflow.GetID()) })
	injectNotify(t, engine2, workflow.GetID(), "after-restart")
	got := waitForDebugNodeValues(engine2, workflow.GetID(), "dbg", 1, 3*time.Second)
	if len(got) != 1 || got[0] != "restart-safe" {
		t.Fatalf("restart release wrong: %v", got)
	}
}

func TestWaitNotifyTwoEnginesShareSQLStore(t *testing.T) {
	ctx := context.Background()
	dbPath := filepath.Join(t.TempDir(), "shared-coordination.db")

	dbA, storeA := openCoordinationTestDB(t, dbPath)
	defer func() { _ = dbA.Close() }()
	dbB, storeB := openCoordinationTestDB(t, dbPath)
	defer func() { _ = dbB.Close() }()

	waitWorkflow := coordinationWaitOnlyFlow("wf-wait-shared")
	engineA := NewWorkflowEngine()
	configureCoordinationEngine(t, engineA, dbA, storeA)
	if _, err := engineA.DeployWorkflow(ctx, waitWorkflow, nil); err != nil {
		t.Fatalf("deploy wait engine: %v", err)
	}
	t.Cleanup(func() { _ = engineA.StopWorkflow(waitWorkflow.GetID()) })

	notifyWorkflow := coordinationNotifyOnlyFlow("wf-notify-shared")
	engineB := NewWorkflowEngine()
	configureCoordinationEngine(t, engineB, dbB, storeB)
	if _, err := engineB.DeployWorkflow(ctx, notifyWorkflow, nil); err != nil {
		t.Fatalf("deploy notify engine: %v", err)
	}
	t.Cleanup(func() { _ = engineB.StopWorkflow(notifyWorkflow.GetID()) })

	injectText(t, engineA, waitWorkflow.GetID(), "injWait", "shared")
	injectNotify(t, engineB, notifyWorkflow.GetID(), "runner-b-one")
	waitForSignalCount(t, storeA, "job-42", 1, 10*time.Second)
	if got := debugNodeValues(engineA, waitWorkflow.GetID(), "dbg"); len(got) != 0 {
		t.Fatalf("shared store released before target: %v", got)
	}
	injectNotify(t, engineB, notifyWorkflow.GetID(), "runner-b-two")
	got := waitForDebugNodeValues(engineA, waitWorkflow.GetID(), "dbg", 1, 3*time.Second)
	if len(got) != 1 || got[0] != "shared" {
		t.Fatalf("shared-store release wrong: %v", got)
	}
}

type failingSaveDurableStore struct {
	*FakeDurableStore
	err  error
	fail atomic.Bool
}

func (s *failingSaveDurableStore) SaveInboxItem(item *DurableInboxItem) error {
	if s.fail.Load() {
		return s.err
	}
	return s.FakeDurableStore.SaveInboxItem(item)
}

func TestEmitDurableReportsInboxPersistenceFailure(t *testing.T) {
	coordinationStore, _ := entityCoordinationTestStore(t, true)
	workflow := coordinationFlow("wf-durable-emit-error", 0)
	engine := NewWorkflowEngine()
	engine.CoordinationStore = coordinationStore
	durable := &failingSaveDurableStore{FakeDurableStore: NewFakeDurableStore(), err: errors.New("forced inbox write failure")}
	durable.fail.Store(true)
	engine.DurableInboxStore = durable
	if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("deploy failed: %v", err)
	}
	t.Cleanup(func() { _ = engine.StopWorkflow(workflow.GetID()) })

	err := engine.EmitDurable(workflow.GetID(), "wait", nodestore.NewMessage().SetPayload("parked"), []string{"output_1"})
	if err == nil || !strings.Contains(err.Error(), "forced inbox write failure") {
		t.Fatalf("EmitDurable must surface inbox persistence failure, got %v", err)
	}
}

func TestWaitEmissionFailureRequeuesAndLaterReleases(t *testing.T) {
	coordinationStore, _ := entityCoordinationTestStore(t, true)
	workflow := coordinationFlow("wf-wait-emit-retry", 0)
	durable := &failingSaveDurableStore{FakeDurableStore: NewFakeDurableStore(), err: errors.New("forced downstream write failure")}
	engine := NewWorkflowEngine()
	engine.CoordinationStore = coordinationStore
	engine.DurableInboxStore = durable
	if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("deploy failed: %v", err)
	}

	injectText(t, engine, workflow.GetID(), "injWait", "retry-me")
	_ = waitForWaiterCount(t, coordinationStore, workflow.GetID(), "wait", 1, 2*time.Second)
	waitForDurableInboxEmpty(t, engine.DurableInboxStore, workflow.GetID(), 2*time.Second)

	// Once the message is parked, make every downstream durable inbox write
	// fail and satisfy the signal directly. The wait row must be nacked and
	// retained rather than vanish with its consumed count.
	durable.fail.Store(true)
	if err := coordinationStore.IncrementSignal(context.Background(), "job-42", nil, 0); err != nil {
		t.Fatal(err)
	}
	if err := coordinationStore.IncrementSignal(context.Background(), "job-42", nil, 0); err != nil {
		t.Fatal(err)
	}
	failureDeadline := time.Now().Add(2 * time.Second)
	observedFailure := false
	for time.Now().Before(failureDeadline) {
		_, _, events, _ := engine.GetWorkflowSnapshot(workflow.GetID(), 0)
		for _, ev := range events {
			if ev.NodeID == "wait" && ev.Level == "error" && strings.Contains(ev.Message, "waiter requeued for retry") {
				observedFailure = true
				break
			}
		}
		if observedFailure {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !observedFailure {
		t.Fatal("forced downstream failure was not exercised by the wait poller")
	}
	_ = waitForWaiterCount(t, coordinationStore, workflow.GetID(), "wait", 1, 2*time.Second)
	if got := debugNodeValues(engine, workflow.GetID(), "dbg"); len(got) != 0 {
		t.Fatalf("failed durable emission must not reach debug: %v", got)
	}

	if err := engine.StopWorkflow(workflow.GetID()); err != nil {
		t.Fatalf("stop failed-deployment engine: %v", err)
	}
	time.Sleep(50 * time.Millisecond)
	durable.fail.Store(false)
	if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("recovery deploy failed: %v", err)
	}
	t.Cleanup(func() { _ = engine.StopWorkflow(workflow.GetID()) })
	got := waitForDebugNodeValues(engine, workflow.GetID(), "dbg", 1, 3*time.Second)
	if len(got) != 1 || got[0] != "retry-me" {
		t.Fatalf("requeued waiter did not release after recovery: %v", got)
	}
}

// entityCoordinationTestStore builds the coordination store on a fresh
// temp SQLite database. shortClaimTTL shortens the ownership lease for
// crash/reclaim tests.
func entityCoordinationTestStore(t *testing.T, shortClaimTTL bool) (*nodestore.EntityCoordinationStore, *sql.DB) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(filepath.Join(t.TempDir(), "coordination.db"))+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	stores, err := nodestore.NewRunStoresFromDB(db)
	if err != nil {
		t.Fatalf("NewRunStoresFromDB: %v", err)
	}
	if shortClaimTTL {
		stores.Coordination.SetCoordinationClaimTTLForTest(2 * time.Second)
	}
	return stores.Coordination, db
}
