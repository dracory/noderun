//go:build integration

package integrationtests

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dracory/nodebase"
	_ "github.com/dracory/nodebase/delay"
	_ "github.com/dracory/nodebase/trigger"
	noderunner "github.com/dracory/noderunner"
	"github.com/dracory/nodestore"
)

type orderedTimerRecorder struct {
	*nodebase.BaseNode
	mu       sync.Mutex
	payloads []string
}

func (n *orderedTimerRecorder) Execute(_ context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	n.mu.Lock()
	n.payloads = append(n.payloads, fmt.Sprintf("%v", input.GetPayload()))
	n.mu.Unlock()
	return input, nil
}

func registerOrderedTimerRecorder(t *testing.T, engine *noderunner.WorkflowEngine, rec *orderedTimerRecorder) {
	t.Helper()
	if err := engine.RegisterNodeType("timer-rec", func(node nodestore.NodeInterface, _ nodebase.NodeHost) (nodebase.NodeExecutor, error) {
		rec.BaseNode = nodebase.NewBaseNode(node)
		return rec, nil
	}); err != nil {
		t.Fatalf("register timer recorder: %v", err)
	}
}

func timerTestWorkflow(target *testDatabase, delayData map[string]interface{}) nodestore.WorkflowInterface {
	return nodestore.NewWorkflow(target.workflow).
		SetID(target.workflow).
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("del", "delay").SetData(delayData),
			nodestore.NewNode("rec", "timer-rec").SetData(map[string]interface{}{}),
		}).
		SetEdges([]nodestore.EdgeInterface{
			nodestore.NewEdge("e-src-del", "src", "del"),
			nodestore.NewEdge("e-del-rec", "del", "rec"),
		})
}

func deployTimerTestFlow(t *testing.T, target *testDatabase, engine *noderunner.WorkflowEngine, delayData map[string]interface{}, rec *orderedTimerRecorder) {
	t.Helper()
	engine.DurableInboxStore = target.store
	registerOrderedTimerRecorder(t, engine, rec)
	if _, err := engine.DeployWorkflow(context.Background(), timerTestWorkflow(target, delayData), nil); err != nil {
		t.Fatalf("deploy timer flow: %v", err)
	}
}

func waitForTimerPayloads(t *testing.T, rec *orderedTimerRecorder, count int, timeout time.Duration) []string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		rec.mu.Lock()
		got := append([]string(nil), rec.payloads...)
		rec.mu.Unlock()
		if len(got) >= count {
			return got
		}
		time.Sleep(10 * time.Millisecond)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	t.Fatalf("timed out waiting for %d payloads; got %#v", count, rec.payloads)
	return nil
}

func timerLocations(t *testing.T, target *testDatabase) []nodestore.RunLocationView {
	t.Helper()
	locations, err := target.store.RunLocations(context.Background(), target.workflow)
	if err != nil {
		t.Fatalf("list run locations: %v", err)
	}
	out := []nodestore.RunLocationView{}
	for _, loc := range locations {
		if loc.Kind == nodestore.RunLocationKindTimer {
			out = append(out, loc)
		}
	}
	return out
}

// TestDurableDelayRestartFiresOverdueOnce proves a fixed-delay row survives
// a runner restart, is visible through the operator projection without
// payload text, and fires exactly once after its deadline has passed.
func TestDurableDelayRestartFiresOverdueOnce(t *testing.T) {
	target := openTestDatabase(t, "sqlite")
	target.store.SetTravellerExecution(true)
	ctx := context.Background()
	delayData := map[string]interface{}{
		"pauseType":    "delay",
		"timeout":      float64(300),
		"timeoutUnits": "milliseconds",
	}

	engine1 := noderunner.NewWorkflowEngine()
	engine1.RunnerID = "timer-restart-1"
	engine1.SetTravellerExecution(true)
	rec1 := &orderedTimerRecorder{}
	deployTimerTestFlow(t, target, engine1, delayData, rec1)

	if _, _, err := engine1.InjectMessage(target.workflow, "src", nodestore.NewMessage().SetPayload("held")); err != nil {
		t.Fatalf("inject held message: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	locations := timerLocations(t, target)
	if len(locations) != 1 {
		t.Fatalf("timer locations len=%d, want 1", len(locations))
	}
	if locations[0].DueAt == "" || locations[0].Action != "delay-release" || locations[0].PayloadHash == "" || locations[0].PayloadSize == 0 {
		t.Fatalf("timer projection missing operator fields: %+v", locations[0])
	}

	_ = engine1.StopWorkflow(target.workflow)
	time.Sleep(350 * time.Millisecond) // pass the original deadline while down

	engine2 := noderunner.NewWorkflowEngine()
	engine2.RunnerID = "timer-restart-2"
	engine2.SetTravellerExecution(true)
	rec2 := &orderedTimerRecorder{}
	deployTimerTestFlow(t, target, engine2, delayData, rec2)
	defer func() { _ = engine2.StopWorkflow(target.workflow) }()

	got := waitForTimerPayloads(t, rec2, 1, 3*time.Second)
	if got[0] != "held" {
		t.Fatalf("payloads=%#v", got)
	}
	time.Sleep(120 * time.Millisecond)
	rec2.mu.Lock()
	if len(rec2.payloads) != 1 {
		t.Fatalf("timer fired %d times: %#v", len(rec2.payloads), rec2.payloads)
	}
	rec2.mu.Unlock()
	if rows := timerLocations(t, target); len(rows) != 0 {
		t.Fatalf("completed timer rows remained: %#v", rows)
	}
	_ = ctx
}

// TestDurableDelayResetAndFlush verifies reset cancels persisted rows and
// flush re-arms them for immediate ordered recovery inside the command's
// write-set.
func TestDurableDelayResetAndFlush(t *testing.T) {
	target := openTestDatabase(t, "sqlite")
	delayData := map[string]interface{}{
		"pauseType":    "delay",
		"timeout":      float64(30),
		"timeoutUnits": "seconds",
	}
	engine := noderunner.NewWorkflowEngine()
	engine.RunnerID = "timer-reset-flush"
	rec := &orderedTimerRecorder{}
	deployTimerTestFlow(t, target, engine, delayData, rec)
	defer func() { _ = engine.StopWorkflow(target.workflow) }()

	inject := func(msg nodestore.MessageInterface) {
		t.Helper()
		if _, _, err := engine.InjectMessage(target.workflow, "src", msg); err != nil {
			t.Fatalf("inject: %v", err)
		}
	}
	inject(nodestore.NewMessage().SetPayload("drop-me"))
	deadline := time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	inject(nodestore.NewMessage().SetMetadata(map[string]interface{}{"reset": true}))
	deadline = time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if rows := timerLocations(t, target); len(rows) != 0 {
		t.Fatalf("reset left timer rows: %#v", rows)
	}
	time.Sleep(100 * time.Millisecond)
	rec.mu.Lock()
	if len(rec.payloads) != 0 {
		t.Fatalf("reset message was delivered: %#v", rec.payloads)
	}
	rec.mu.Unlock()

	inject(nodestore.NewMessage().SetPayload("flush-me"))
	deadline = time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	inject(nodestore.NewMessage().SetMetadata(map[string]interface{}{"flush": true}))
	got := waitForTimerPayloads(t, rec, 1, 3*time.Second)
	if got[0] != "flush-me" {
		t.Fatalf("flush payloads=%#v", got)
	}
}

// TestDurableRateRestartPreservesOrder proves queued rate rows survive a
// restart and overdue catch-up remains ordered even when deadlines coalesce.
func TestDurableRateRestartPreservesOrder(t *testing.T) {
	target := openTestDatabase(t, "sqlite")
	delayData := map[string]interface{}{
		"pauseType":   "rate",
		"rate":        float64(1),
		"nbRateUnits": float64(250),
		"rateUnits":   "millisecond",
		"rateType":    "all",
		"drop":        false,
	}
	engine1 := noderunner.NewWorkflowEngine()
	engine1.RunnerID = "rate-restart-1"
	rec1 := &orderedTimerRecorder{}
	deployTimerTestFlow(t, target, engine1, delayData, rec1)

	for _, payload := range []string{"rate-1", "rate-2", "rate-3"} {
		if err := engine1.DeliverSync(target.workflow, "src", nodestore.NewMessage().SetPayload(payload), nil); err != nil {
			t.Fatalf("inject %s: %v", payload, err)
		}
	}
	waitForTimerPayloads(t, rec1, 1, 2*time.Second)
	deadline := time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if rows := timerLocations(t, target); len(rows) < 2 {
		t.Fatalf("queued rate rows missing before restart: %#v", rows)
	}
	_ = engine1.StopWorkflow(target.workflow)
	time.Sleep(550 * time.Millisecond) // both queued rows are overdue now

	engine2 := noderunner.NewWorkflowEngine()
	engine2.RunnerID = "rate-restart-2"
	rec2 := &orderedTimerRecorder{}
	deployTimerTestFlow(t, target, engine2, delayData, rec2)
	defer func() { _ = engine2.StopWorkflow(target.workflow) }()
	got := waitForTimerPayloads(t, rec2, 2, 4*time.Second)
	if got[0] != "rate-2" || got[1] != "rate-3" {
		t.Fatalf("rate recovery order=%#v", got)
	}
}

func triggerTestWorkflow(target *testDatabase, triggerData map[string]interface{}) nodestore.WorkflowInterface {
	return nodestore.NewWorkflow(target.workflow).
		SetID(target.workflow).
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("trg", "trigger").SetData(triggerData),
			nodestore.NewNode("rec", "timer-rec").SetData(map[string]interface{}{}),
		}).
		SetEdges([]nodestore.EdgeInterface{
			nodestore.NewEdge("e-src-trg", "src", "trg"),
			nodestore.NewEdge("e-trg-rec-1", "trg", "rec").SetSourceKey("output_1"),
			nodestore.NewEdge("e-trg-rec-2", "trg", "rec").SetSourceKey("output_2"),
		})
}

func deployTriggerTestFlow(t *testing.T, target *testDatabase, engine *noderunner.WorkflowEngine, triggerData map[string]interface{}, rec *orderedTimerRecorder) {
	t.Helper()
	engine.DurableInboxStore = target.store
	registerOrderedTimerRecorder(t, engine, rec)
	if _, err := engine.DeployWorkflow(context.Background(), triggerTestWorkflow(target, triggerData), nil); err != nil {
		t.Fatalf("deploy trigger flow: %v", err)
	}
}

// TestDurableTriggerWaitRestartFiresOp2Once proves trigger op2 state survives
// restart and uses the arming snapshot rather than being recreated in memory.
func TestDurableTriggerWaitRestartFiresOp2Once(t *testing.T) {
	target := openTestDatabase(t, "sqlite")
	triggerData := map[string]interface{}{
		"then":     "wait",
		"op1type":  "payload",
		"op2":      "done",
		"op2type":  "str",
		"duration": float64(250),
		"units":    "ms",
		"outputs":  float64(2),
	}
	engine1 := noderunner.NewWorkflowEngine()
	engine1.RunnerID = "trigger-restart-1"
	rec1 := &orderedTimerRecorder{}
	deployTriggerTestFlow(t, target, engine1, triggerData, rec1)
	if err := engine1.DeliverSync(target.workflow, "src", nodestore.NewMessage().SetPayload("go"), nil); err != nil {
		t.Fatalf("deliver trigger input: %v", err)
	}
	waitForTimerPayloads(t, rec1, 1, time.Second)
	deadline := time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if rows := timerLocations(t, target); len(rows) != 1 {
		t.Fatalf("trigger timer rows before restart=%d", len(rows))
	}
	_ = engine1.StopWorkflow(target.workflow)
	time.Sleep(300 * time.Millisecond)

	engine2 := noderunner.NewWorkflowEngine()
	engine2.RunnerID = "trigger-restart-2"
	rec2 := &orderedTimerRecorder{}
	deployTriggerTestFlow(t, target, engine2, triggerData, rec2)
	defer func() { _ = engine2.StopWorkflow(target.workflow) }()
	got := waitForTimerPayloads(t, rec2, 1, 3*time.Second)
	if got[0] != "done" {
		t.Fatalf("op2 payloads=%#v", got)
	}
	time.Sleep(100 * time.Millisecond)
	rec2.mu.Lock()
	if len(rec2.payloads) != 1 {
		t.Fatalf("op2 fired %d times: %#v", len(rec2.payloads), rec2.payloads)
	}
	rec2.mu.Unlock()
}

// TestDurableTriggerBlockSurvivesRestart proves a zero-duration block is
// durable state rather than a due timer: restart keeps blocking until reset,
// and reset cancels the durable row so later inputs pass again.
func TestDurableTriggerBlockSurvivesRestart(t *testing.T) {
	target := openTestDatabase(t, "sqlite")
	triggerData := map[string]interface{}{
		"then":     "block",
		"op1type":  "payload",
		"duration": float64(0),
		"units":    "ms",
		"outputs":  float64(1),
	}
	engine1 := noderunner.NewWorkflowEngine()
	engine1.RunnerID = "trigger-block-1"
	rec1 := &orderedTimerRecorder{}
	deployTriggerTestFlow(t, target, engine1, triggerData, rec1)
	if err := engine1.DeliverSync(target.workflow, "src", nodestore.NewMessage().SetPayload("first"), nil); err != nil {
		t.Fatalf("deliver first: %v", err)
	}
	waitForTimerPayloads(t, rec1, 1, time.Second)
	deadline := time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if rows := timerLocations(t, target); len(rows) != 1 {
		t.Fatalf("block state rows=%d", len(rows))
	}
	_ = engine1.StopWorkflow(target.workflow)

	engine2 := noderunner.NewWorkflowEngine()
	engine2.RunnerID = "trigger-block-2"
	rec2 := &orderedTimerRecorder{}
	deployTriggerTestFlow(t, target, engine2, triggerData, rec2)
	defer func() { _ = engine2.StopWorkflow(target.workflow) }()
	if err := engine2.DeliverSync(target.workflow, "src", nodestore.NewMessage().SetPayload("blocked"), nil); err != nil {
		t.Fatalf("deliver blocked: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	rec2.mu.Lock()
	if len(rec2.payloads) != 0 {
		t.Fatalf("blocked input emitted after restart: %#v", rec2.payloads)
	}
	rec2.mu.Unlock()

	reset := nodestore.NewMessage().SetMetadata(map[string]interface{}{"reset": true})
	if err := engine2.DeliverSync(target.workflow, "src", reset, nil); err != nil {
		t.Fatalf("deliver reset: %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if rows := timerLocations(t, target); len(rows) != 0 {
		t.Fatalf("reset left trigger rows: %#v", rows)
	}
	if err := engine2.DeliverSync(target.workflow, "src", nodestore.NewMessage().SetPayload("after-reset"), nil); err != nil {
		t.Fatalf("deliver after reset: %v", err)
	}
	got := waitForTimerPayloads(t, rec2, 1, time.Second)
	if got[0] != "after-reset" {
		t.Fatalf("after reset payloads=%#v", got)
	}
}

// TestDurableTriggerLoopRestartContinues proves loop state and its next
// interval survive restart without depending on the old runner's memory.
func TestDurableTriggerLoopRestartContinues(t *testing.T) {
	target := openTestDatabase(t, "sqlite")
	triggerData := map[string]interface{}{
		"then":     "loop",
		"op1type":  "payload",
		"duration": float64(-150),
		"units":    "ms",
		"outputs":  float64(1),
	}
	engine1 := noderunner.NewWorkflowEngine()
	engine1.RunnerID = "trigger-loop-1"
	rec1 := &orderedTimerRecorder{}
	deployTriggerTestFlow(t, target, engine1, triggerData, rec1)
	if err := engine1.DeliverSync(target.workflow, "src", nodestore.NewMessage().SetPayload("tick"), nil); err != nil {
		t.Fatalf("deliver loop input: %v", err)
	}
	waitForTimerPayloads(t, rec1, 1, time.Second)
	deadline := time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if rows := timerLocations(t, target); len(rows) != 1 {
		t.Fatalf("loop rows before restart=%d", len(rows))
	}
	_ = engine1.StopWorkflow(target.workflow)
	time.Sleep(200 * time.Millisecond)

	engine2 := noderunner.NewWorkflowEngine()
	engine2.RunnerID = "trigger-loop-2"
	rec2 := &orderedTimerRecorder{}
	deployTriggerTestFlow(t, target, engine2, triggerData, rec2)
	got := waitForTimerPayloads(t, rec2, 2, 3*time.Second)
	if got[0] != "tick" || got[1] != "tick" {
		t.Fatalf("loop restart payloads=%#v", got)
	}
	_ = engine2.StopWorkflow(target.workflow)
	rec2.mu.Lock()
	countAtStop := len(rec2.payloads)
	rec2.mu.Unlock()
	time.Sleep(220 * time.Millisecond)
	rec2.mu.Lock()
	if len(rec2.payloads) != countAtStop {
		t.Fatalf("loop kept firing after stop: before=%d after=%d", countAtStop, len(rec2.payloads))
	}
	rec2.mu.Unlock()
}

type timerWriteSetCrashStore struct {
	*nodestore.EntityInboxStore
	failures atomic.Int64
	armed    atomic.Bool
}

func (s *timerWriteSetCrashStore) BeginInboxWriteSet(ctx context.Context) (noderunner.InboxWriteSet, error) {
	writeSet, err := s.EntityInboxStore.BeginInboxWriteSet(ctx)
	if err != nil {
		return nil, err
	}
	return &timerWriteSetCrashTx{InboxWriteSet: writeSet, failures: &s.failures, armed: &s.armed}, nil
}

type timerWriteSetCrashTx struct {
	noderunner.InboxWriteSet
	failures *atomic.Int64
	armed    *atomic.Bool
}

func (w *timerWriteSetCrashTx) PutRunTimer(timer *noderunner.RunTimer) error {
	return w.InboxWriteSet.(interface {
		PutRunTimer(*noderunner.RunTimer) error
	}).PutRunTimer(timer)
}

func (w *timerWriteSetCrashTx) CancelRunTimers(workflowID, nodeID, group, key string) error {
	return w.InboxWriteSet.(interface {
		CancelRunTimers(string, string, string, string) error
	}).CancelRunTimers(workflowID, nodeID, group, key)
}

func (w *timerWriteSetCrashTx) CompleteRunTimer(timerID, fireToken string) error {
	if err := w.InboxWriteSet.(interface{ CompleteRunTimer(string, string) error }).CompleteRunTimer(timerID, fireToken); err != nil {
		return err
	}
	w.armed.Store(true)
	return nil
}

func (w *timerWriteSetCrashTx) ConfirmInboxClaim(workflowID, id, runnerID string, ttl time.Duration) (bool, error) {
	confirmed, err := w.InboxWriteSet.ConfirmInboxClaim(workflowID, id, runnerID, ttl)
	if err != nil || !confirmed {
		return confirmed, err
	}
	for {
		remaining := w.failures.Load()
		if remaining <= 0 || !w.armed.Load() {
			return confirmed, err
		}
		if w.failures.CompareAndSwap(remaining, remaining-1) {
			_ = w.InboxWriteSet.Rollback()
			return false, fmt.Errorf("simulated timer write-set crash")
		}
	}
}

// TestDurableTimerWriteSetCrashRetriesExactlyOnce fails the first control-row
// write-set after materialization. The timer row must not be lost with the
// rolled-back slice, and the retried control row must complete it exactly once.
func TestDurableTimerWriteSetCrashRetriesExactlyOnce(t *testing.T) {
	target := openTestDatabase(t, "sqlite")
	crashStore := &timerWriteSetCrashStore{EntityInboxStore: target.store}
	crashStore.failures.Store(1)
	delayData := map[string]interface{}{
		"pauseType":    "delay",
		"timeout":      float64(80),
		"timeoutUnits": "milliseconds",
	}
	engine := noderunner.NewWorkflowEngine()
	engine.RunnerID = "timer-write-set-crash"
	rec := &orderedTimerRecorder{}
	engine.DurableInboxStore = crashStore
	registerOrderedTimerRecorder(t, engine, rec)
	if _, err := engine.DeployWorkflow(context.Background(), timerTestWorkflow(target, delayData), nil); err != nil {
		t.Fatalf("deploy timer crash flow: %v", err)
	}
	defer func() { _ = engine.StopWorkflow(target.workflow) }()
	if err := engine.DeliverSync(target.workflow, "src", nodestore.NewMessage().SetPayload("crash-safe"), nil); err != nil {
		t.Fatalf("deliver crash-safe input: %v", err)
	}
	got := waitForTimerPayloads(t, rec, 1, 4*time.Second)
	if got[0] != "crash-safe" {
		t.Fatalf("crash payloads=%#v", got)
	}
	time.Sleep(150 * time.Millisecond)
	rec.mu.Lock()
	if len(rec.payloads) != 1 {
		t.Fatalf("write-set crash fired %d times: %#v", len(rec.payloads), rec.payloads)
	}
	rec.mu.Unlock()
	if rows := timerLocations(t, target); len(rows) != 0 {
		t.Fatalf("timer rows remained after crash recovery: %#v", rows)
	}
}

// TestDurableRateTopicDropAndToFrontState proves the durable representation
// preserves the limiter shapes memory mode exposes: per-topic latest rows
// coalesce, while FIFO/toFront rows carry deterministic due ordering.
func TestDurableRateTopicDropAndToFrontState(t *testing.T) {
	t.Run("fifo-to-front", func(t *testing.T) {
		target := openTestDatabase(t, "sqlite")
		delayData := map[string]interface{}{
			"pauseType": "rate", "rate": float64(1), "nbRateUnits": float64(30), "rateUnits": "second",
			"rateType": "all", "drop": false,
		}
		engine := noderunner.NewWorkflowEngine()
		rec := &orderedTimerRecorder{}
		deployTimerTestFlow(t, target, engine, delayData, rec)
		defer func() { _ = engine.StopWorkflow(target.workflow) }()
		deliver := func(payload string, metadata map[string]interface{}) {
			t.Helper()
			msg := nodestore.NewMessage().SetID(payload).SetPayload(payload)
			if metadata != nil {
				msg.SetMetadata(metadata)
			}
			if err := engine.DeliverSync(target.workflow, "src", msg, nil); err != nil {
				t.Fatalf("deliver %s: %v", payload, err)
			}
		}
		deliver("first", nil)
		deliver("queued-1", nil)
		deliver("queued-2", nil)
		deliver("priority", map[string]interface{}{"toFront": true})
		rows, err := target.store.ListRunTimers(context.Background(), target.workflow, "del", "rate|")
		if err != nil {
			t.Fatalf("list rate rows: %v", err)
		}
		releasePayloads := []string{}
		for _, row := range rows {
			if row.Action == "rate-release" {
				releasePayloads = append(releasePayloads, fmt.Sprintf("%v", row.Payload.GetPayload()))
			}
		}
		want := []string{"priority", "queued-1", "queued-2"}
		if fmt.Sprintf("%v", releasePayloads) != fmt.Sprintf("%v", want) {
			t.Fatalf("release order=%v want %v", releasePayloads, want)
		}
		for i := 1; i < len(rows); i++ {
			if rows[i-1].DueAt.After(rows[i].DueAt) {
				t.Fatalf("rows not due ordered: %+v", rows)
			}
		}
	})

	t.Run("topic-latest", func(t *testing.T) {
		target := openTestDatabase(t, "sqlite")
		delayData := map[string]interface{}{
			"pauseType": "rate", "rate": float64(1), "nbRateUnits": float64(30), "rateUnits": "second",
			"rateType": "topic", "drop": false,
		}
		engine := noderunner.NewWorkflowEngine()
		rec := &orderedTimerRecorder{}
		deployTimerTestFlow(t, target, engine, delayData, rec)
		defer func() { _ = engine.StopWorkflow(target.workflow) }()
		deliver := func(payload, topic string) {
			t.Helper()
			msg := nodestore.NewMessage().SetID(payload).SetPayload(payload).SetMetadata(map[string]interface{}{"topic": topic})
			if err := engine.DeliverSync(target.workflow, "src", msg, nil); err != nil {
				t.Fatalf("deliver %s: %v", payload, err)
			}
		}
		deliver("a1", "a")
		deliver("a2", "a")
		deliver("a3", "a")
		deliver("b1", "b")
		rows, err := target.store.ListRunTimers(context.Background(), target.workflow, "del", "rate|a")
		if err != nil {
			t.Fatalf("list topic rows: %v", err)
		}
		releases := []nodestore.RunTimer{}
		for _, row := range rows {
			if row.Action == "rate-release" {
				releases = append(releases, row)
			}
		}
		if len(releases) != 1 || releases[0].Payload.GetPayload() != "a3" {
			t.Fatalf("topic latest rows=%+v", releases)
		}
	})
}

// TestDurableRateFlushLimitReleasesMessagesOnly proves numeric rate flush
// counts message rows, not the limiter window state row.
func TestDurableRateFlushLimitReleasesMessagesOnly(t *testing.T) {
	target := openTestDatabase(t, "sqlite")
	delayData := map[string]interface{}{
		"pauseType": "rate", "rate": float64(1), "nbRateUnits": float64(30), "rateUnits": "second",
		"rateType": "all", "drop": false,
	}
	engine := noderunner.NewWorkflowEngine()
	rec := &orderedTimerRecorder{}
	deployTimerTestFlow(t, target, engine, delayData, rec)
	defer func() { _ = engine.StopWorkflow(target.workflow) }()
	deliver := func(msg nodestore.MessageInterface) {
		t.Helper()
		if err := engine.DeliverSync(target.workflow, "src", msg, nil); err != nil {
			t.Fatalf("deliver: %v", err)
		}
	}
	deliver(nodestore.NewMessage().SetPayload("first"))
	deliver(nodestore.NewMessage().SetPayload("queued-1"))
	deliver(nodestore.NewMessage().SetPayload("queued-2"))
	waitForTimerPayloads(t, rec, 1, time.Second)
	deliver(nodestore.NewMessage().SetMetadata(map[string]interface{}{"flush": float64(1)}))
	got := waitForTimerPayloads(t, rec, 2, 2*time.Second)
	if got[1] != "queued-1" {
		t.Fatalf("first flushed payload=%#v", got)
	}
	time.Sleep(120 * time.Millisecond)
	rec.mu.Lock()
	if len(rec.payloads) != 2 {
		t.Fatalf("numeric flush released too many messages: %#v", rec.payloads)
	}
	rec.mu.Unlock()
	deliver(nodestore.NewMessage().SetMetadata(map[string]interface{}{"flush": true}))
	got = waitForTimerPayloads(t, rec, 3, 2*time.Second)
	if got[2] != "queued-2" {
		t.Fatalf("remaining flush payload=%#v", got)
	}
}

// TestDurableTimerOperatorRelease validates the operator inspection/action
// contract for timer-held work: release fires now; hold/retry/move remain
// invalid for timer rows.
func TestDurableTimerOperatorRelease(t *testing.T) {
	target := openTestDatabase(t, "sqlite")
	delayData := map[string]interface{}{
		"pauseType":    "delay",
		"timeout":      float64(30),
		"timeoutUnits": "seconds",
	}
	engine := noderunner.NewWorkflowEngine()
	rec := &orderedTimerRecorder{}
	deployTimerTestFlow(t, target, engine, delayData, rec)
	defer func() { _ = engine.StopWorkflow(target.workflow) }()
	if err := engine.DeliverSync(target.workflow, "src", nodestore.NewMessage().SetPayload("operator-release"), nil); err != nil {
		t.Fatalf("deliver held input: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	rows := timerLocations(t, target)
	if len(rows) != 1 {
		t.Fatalf("timer rows=%d", len(rows))
	}
	if rows[0].PayloadHash == "" || rows[0].PayloadSize == 0 || rows[0].DueAt == "" {
		t.Fatalf("operator timer projection incomplete: %+v", rows[0])
	}
	for _, operation := range []string{"hold", "retry", "move"} {
		if _, err := engine.ApplyRunLocationOperation(context.Background(), noderunner.RunLocationOperationRequest{
			WorkflowID: target.workflow, ItemID: rows[0].ID, Operation: operation, Operator: "tester",
		}); err == nil {
			t.Fatalf("timer operation %q succeeded", operation)
		}
	}
	if _, err := engine.ApplyRunLocationOperation(context.Background(), noderunner.RunLocationOperationRequest{
		WorkflowID: target.workflow, ItemID: rows[0].ID, Operation: noderunner.RunLocationOperationRelease, Operator: "tester",
	}); err != nil {
		t.Fatalf("release timer: %v", err)
	}
	got := waitForTimerPayloads(t, rec, 1, 2*time.Second)
	if got[0] != "operator-release" {
		t.Fatalf("operator release payloads=%#v", got)
	}
}

// TestDurableTriggerBranchTimerHeldJournal proves the op2 branch parked in a
// durable trigger timer is staged in the traveller journal as a timer-held
// instance while armed, and becomes terminal when the timer is reset. Before
// the fix the branch only existed inside the opaque timer-row payload, so the
// DAG showed the input vanish with no visible continuation.
func TestDurableTriggerBranchTimerHeldJournal(t *testing.T) {
	target := openTestDatabase(t, "sqlite")
	triggerData := map[string]interface{}{
		"then":     "wait",
		"op1type":  "payload",
		"op2":      "done",
		"op2type":  "str",
		"duration": float64(30),
		"units":    "s",
		"outputs":  float64(2),
	}
	engine := noderunner.NewWorkflowEngine()
	engine.RunnerID = "trigger-journal-runner"
	engine.TravelJournal = noderunner.JournalOptions{Enabled: true}
	rec := &orderedTimerRecorder{}
	deployTriggerTestFlow(t, target, engine, triggerData, rec)
	defer func() { _ = engine.StopWorkflow(target.workflow) }()

	if err := engine.DeliverSync(target.workflow, "src", nodestore.NewMessage().SetPayload("go"), nil); err != nil {
		t.Fatalf("deliver trigger input: %v", err)
	}
	waitForTimerPayloads(t, rec, 1, 2*time.Second)

	// Wait for the arming write-set to commit the durable timer row.
	deadline := time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if rows := timerLocations(t, target); len(rows) != 1 {
		t.Fatalf("trigger timer rows=%d, want 1", len(rows))
	}

	// The parked op2 branch must be visible as a timer-state journal instance
	// located at the trigger node, parented to the consumed input instance.
	branch := findTimerHeldBranch(t, target, "trg")
	if branch == nil {
		entities, _ := target.entityStore.EntityListByAttribute(context.Background(), journalInstanceType, "workflow_id", target.workflow)
		for _, entity := range entities {
			attrs, _ := target.entityStore.EntityAttributeList(context.Background(), entity.GetID())
			parts := []string{}
			for _, a := range attrs {
				if a.GetKey() == "state" || a.GetKey() == "location_node_id" || a.GetKey() == "timer_staged" || a.GetKey() == "parent_instance_id" {
					parts = append(parts, a.GetKey()+"="+a.GetValue())
				}
			}
			t.Logf("instance %s: %v", entity.GetID(), parts)
		}
		t.Fatalf("no timer-held branch instance staged for the armed trigger timer (%d instances)", len(entities))
	}
	if branch.ParentInstanceID == "" {
		t.Fatalf("timer-held branch has no parent instance edge")
	}
	if branch.LocationNodeID != "trg" {
		t.Fatalf("timer-held branch location=%q, want trg", branch.LocationNodeID)
	}

	// Reset cancels the timer: the staged branch must become terminal rather
	// than linger as a live timer-held instance.
	resetMsg := nodestore.NewMessage().SetPayload("reset")
	resetMsg.SetMetadata(map[string]any{"reset": true})
	if err := engine.DeliverSync(target.workflow, "src", resetMsg, nil); err != nil {
		t.Fatalf("deliver reset: %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if rows := timerLocations(t, target); len(rows) != 0 {
		t.Fatalf("timer rows after reset=%d, want 0", len(rows))
	}
	state := journalInstanceState(t, target, branch.ID)
	if state == "timer" {
		t.Fatalf("branch instance still timer-held after reset; cancellation did not terminate it")
	}
	if state != "completed" {
		t.Fatalf("branch instance state after reset=%q, want completed (terminal)", state)
	}
}

type timerBranchView struct {
	ID               string
	ParentInstanceID string
	LocationNodeID   string
}

func findTimerHeldBranch(t *testing.T, target *testDatabase, nodeID string) *timerBranchView {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		entities, err := target.entityStore.EntityListByAttribute(context.Background(), journalInstanceType, "workflow_id", target.workflow)
		if err != nil {
			t.Fatalf("list journal instances: %v", err)
		}
		for _, entity := range entities {
			state, _, _ := target.entityStore.AttributeGetString(context.Background(), entity.GetID(), "state")
			location, _, _ := target.entityStore.AttributeGetString(context.Background(), entity.GetID(), "location_node_id")
			if state == "timer" && location == nodeID {
				parent, _, _ := target.entityStore.AttributeGetString(context.Background(), entity.GetID(), "parent_instance_id")
				return &timerBranchView{ID: entity.GetID(), ParentInstanceID: parent, LocationNodeID: location}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	return nil
}

func journalInstanceState(t *testing.T, target *testDatabase, instanceID string) string {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	state := ""
	for time.Now().Before(deadline) {
		state, _, _ = target.entityStore.AttributeGetString(context.Background(), instanceID, "state")
		if state == "completed" {
			return state
		}
		time.Sleep(10 * time.Millisecond)
	}
	return state
}

// TestDurableDelayResetTerminatesHeldInstance proves a reset terminally
// resolves the traveller instance held inside a cancelled delay timer. The
// message is dropped by the reset contract, so the DAG must not keep it as
// live timer-held work forever.
func TestDurableDelayResetTerminatesHeldInstance(t *testing.T) {
	target := openTestDatabase(t, "sqlite")
	delayData := map[string]interface{}{
		"action":   "delay",
		"duration": float64(30),
		"units":    "s",
	}
	engine := noderunner.NewWorkflowEngine()
	engine.RunnerID = "delay-reset-journal-runner"
	engine.TravelJournal = noderunner.JournalOptions{Enabled: true}
	rec := &orderedTimerRecorder{}
	deployTimerTestFlow(t, target, engine, delayData, rec)
	defer func() { _ = engine.StopWorkflow(target.workflow) }()

	if err := engine.DeliverSync(target.workflow, "src", nodestore.NewMessage().SetPayload("held"), nil); err != nil {
		t.Fatalf("deliver delay input: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if rows := timerLocations(t, target); len(rows) != 1 {
		t.Fatalf("delay timer rows=%d, want 1", len(rows))
	}

	held := findTimerHeldBranch(t, target, "del")
	if held == nil {
		t.Fatalf("no timer-held instance staged for the armed delay timer")
	}

	resetMsg := nodestore.NewMessage().SetPayload("reset")
	resetMsg.SetMetadata(map[string]any{"reset": true})
	if err := engine.DeliverSync(target.workflow, "src", resetMsg, nil); err != nil {
		t.Fatalf("deliver reset: %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if rows := timerLocations(t, target); len(rows) != 0 {
		t.Fatalf("timer rows after reset=%d, want 0", len(rows))
	}
	if state := journalInstanceState(t, target, held.ID); state != "completed" {
		t.Fatalf("held instance state after reset=%q, want completed (terminal)", state)
	}
}

// TestDurableTriggerExtendReplacesStagedBranch proves re-arming a trigger in
// extend mode terminally resolves the displaced branch instance: cancellation
// of the superseded timer must not leave phantom timer-held work in the DAG,
// while the replacement branch becomes the live timer-held continuation.
func TestDurableTriggerExtendReplacesStagedBranch(t *testing.T) {
	target := openTestDatabase(t, "sqlite")
	triggerData := map[string]interface{}{
		"then":     "wait",
		"op1type":  "payload",
		"op2":      "done",
		"op2type":  "str",
		"duration": float64(30),
		"units":    "s",
		"outputs":  float64(2),
		"extend":   true,
	}
	engine := noderunner.NewWorkflowEngine()
	engine.RunnerID = "trigger-extend-journal-runner"
	engine.TravelJournal = noderunner.JournalOptions{Enabled: true}
	rec := &orderedTimerRecorder{}
	deployTriggerTestFlow(t, target, engine, triggerData, rec)
	defer func() { _ = engine.StopWorkflow(target.workflow) }()

	if err := engine.DeliverSync(target.workflow, "src", nodestore.NewMessage().SetPayload("first"), nil); err != nil {
		t.Fatalf("deliver first input: %v", err)
	}
	first := findTimerHeldBranch(t, target, "trg")
	if first == nil {
		t.Fatalf("no timer-held branch staged for the first trigger input")
	}

	if err := engine.DeliverSync(target.workflow, "src", nodestore.NewMessage().SetPayload("second"), nil); err != nil {
		t.Fatalf("deliver second input: %v", err)
	}
	// The extend re-arm stages a fresh branch instance for the second input.
	second := first
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		candidate := findTimerHeldBranchOnce(t, target, "trg", first.ID)
		if candidate != nil {
			second = candidate
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if second == first {
		t.Fatalf("no replacement branch staged after extend re-arm")
	}

	// The displaced branch must be terminal rather than live timer-held work.
	if state := journalInstanceState(t, target, first.ID); state != "completed" {
		t.Fatalf("displaced branch state after extend=%q, want completed (terminal)", state)
	}
}

func findTimerHeldBranchOnce(t *testing.T, target *testDatabase, nodeID, excludeID string) *timerBranchView {
	t.Helper()
	entities, err := target.entityStore.EntityListByAttribute(context.Background(), journalInstanceType, "workflow_id", target.workflow)
	if err != nil {
		t.Fatalf("list journal instances: %v", err)
	}
	for _, entity := range entities {
		if entity.GetID() == excludeID {
			continue
		}
		state, _, _ := target.entityStore.AttributeGetString(context.Background(), entity.GetID(), "state")
		location, _, _ := target.entityStore.AttributeGetString(context.Background(), entity.GetID(), "location_node_id")
		if state == "timer" && location == nodeID {
			parent, _, _ := target.entityStore.AttributeGetString(context.Background(), entity.GetID(), "parent_instance_id")
			return &timerBranchView{ID: entity.GetID(), ParentInstanceID: parent, LocationNodeID: location}
		}
	}
	return nil
}

// TestDurableTimerOperatorDeleteResolvesHeldInstance proves operator delete of
// a delay-held timer row terminally resolves the held traveller instance.
// Before the fix the operator path deleted the row bare, leaving the instance
// in timer state permanently with no row behind it.
func TestDurableTimerOperatorDeleteResolvesHeldInstance(t *testing.T) {
	target := openTestDatabase(t, "sqlite")
	delayData := map[string]interface{}{
		"pauseType":    "delay",
		"timeout":      float64(30),
		"timeoutUnits": "seconds",
	}
	engine := noderunner.NewWorkflowEngine()
	engine.RunnerID = "opdelete-delay-runner"
	engine.TravelJournal = noderunner.JournalOptions{Enabled: true}
	rec := &orderedTimerRecorder{}
	deployTimerTestFlow(t, target, engine, delayData, rec)
	defer func() { _ = engine.StopWorkflow(target.workflow) }()

	if err := engine.DeliverSync(target.workflow, "src", nodestore.NewMessage().SetPayload("held"), nil); err != nil {
		t.Fatalf("deliver delay input: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	rows := timerLocations(t, target)
	if len(rows) != 1 {
		t.Fatalf("timer rows=%d, want 1", len(rows))
	}
	held := findTimerHeldBranch(t, target, "del")
	if held == nil {
		t.Fatalf("no timer-held instance staged for the armed delay timer")
	}

	if _, err := engine.ApplyRunLocationOperation(context.Background(), noderunner.RunLocationOperationRequest{
		WorkflowID: target.workflow, ItemID: rows[0].ID, Operation: noderunner.RunLocationOperationDelete, Operator: "tester",
	}); err != nil {
		t.Fatalf("operator delete: %v", err)
	}
	if state := journalInstanceState(t, target, held.ID); state != "completed" {
		t.Fatalf("held instance state after operator delete=%q, want completed (terminal)", state)
	}
}

// TestDurableTriggerOperatorDeleteResolvesBranch proves operator delete of a
// trigger-branch timer row terminally resolves the staged branch instance.
func TestDurableTriggerOperatorDeleteResolvesBranch(t *testing.T) {
	target := openTestDatabase(t, "sqlite")
	triggerData := map[string]interface{}{
		"then":     "wait",
		"op1type":  "payload",
		"op2":      "done",
		"op2type":  "str",
		"duration": float64(30),
		"units":    "s",
		"outputs":  float64(2),
	}
	engine := noderunner.NewWorkflowEngine()
	engine.RunnerID = "opdelete-trigger-runner"
	engine.TravelJournal = noderunner.JournalOptions{Enabled: true}
	rec := &orderedTimerRecorder{}
	deployTriggerTestFlow(t, target, engine, triggerData, rec)
	defer func() { _ = engine.StopWorkflow(target.workflow) }()

	if err := engine.DeliverSync(target.workflow, "src", nodestore.NewMessage().SetPayload("go"), nil); err != nil {
		t.Fatalf("deliver trigger input: %v", err)
	}
	waitForTimerPayloads(t, rec, 1, 2*time.Second)
	deadline := time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	rows := timerLocations(t, target)
	if len(rows) != 1 {
		t.Fatalf("timer rows=%d, want 1", len(rows))
	}
	branch := findTimerHeldBranch(t, target, "trg")
	if branch == nil {
		t.Fatalf("no timer-held branch staged for the armed trigger timer")
	}

	if _, err := engine.ApplyRunLocationOperation(context.Background(), noderunner.RunLocationOperationRequest{
		WorkflowID: target.workflow, ItemID: rows[0].ID, Operation: noderunner.RunLocationOperationDelete, Operator: "tester",
	}); err != nil {
		t.Fatalf("operator delete: %v", err)
	}
	if state := journalInstanceState(t, target, branch.ID); state != "completed" {
		t.Fatalf("branch instance state after operator delete=%q, want completed (terminal)", state)
	}
}

// TestDurableDelayResetMessageNeverTimerHeld proves the reset control message
// itself never lingers in timer state: it is a control message dropped by the
// reset contract, so it must reach a terminal state rather than being armed
// into the very hold it is cancelling.
func TestDurableDelayResetMessageNeverTimerHeld(t *testing.T) {
	target := openTestDatabase(t, "sqlite")
	delayData := map[string]interface{}{
		"pauseType":    "delay",
		"timeout":      float64(30),
		"timeoutUnits": "seconds",
	}
	engine := noderunner.NewWorkflowEngine()
	engine.RunnerID = "reset-phantom-runner"
	engine.TravelJournal = noderunner.JournalOptions{Enabled: true}
	rec := &orderedTimerRecorder{}
	deployTimerTestFlow(t, target, engine, delayData, rec)
	defer func() { _ = engine.StopWorkflow(target.workflow) }()

	if err := engine.DeliverSync(target.workflow, "src", nodestore.NewMessage().SetPayload("held"), nil); err != nil {
		t.Fatalf("deliver delay input: %v", err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	resetMsg := nodestore.NewMessage().SetPayload("reset")
	resetMsg.SetMetadata(map[string]any{"reset": true})
	if err := engine.DeliverSync(target.workflow, "src", resetMsg, nil); err != nil {
		t.Fatalf("deliver reset: %v", err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for len(timerLocations(t, target)) != 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if rows := timerLocations(t, target); len(rows) != 0 {
		t.Fatalf("timer rows after reset=%d, want 0", len(rows))
	}

	// No instance at the delay node may remain in timer state: the held input
	// was dropped by the reset and the reset message itself is consumed control.
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		entities, err := target.entityStore.EntityListByAttribute(context.Background(), journalInstanceType, "workflow_id", target.workflow)
		if err != nil {
			t.Fatalf("list journal instances: %v", err)
		}
		timerState := 0
		nonTerminal := 0
		for _, entity := range entities {
			state, _, _ := target.entityStore.AttributeGetString(context.Background(), entity.GetID(), "state")
			location, _, _ := target.entityStore.AttributeGetString(context.Background(), entity.GetID(), "location_node_id")
			if location != "del" {
				continue
			}
			if state == "timer" {
				timerState++
			}
			if state != "completed" && state != "failed" {
				nonTerminal++
			}
		}
		if timerState == 0 && nonTerminal == 0 {
			return
		}
		if timerState > 0 {
			time.Sleep(10 * time.Millisecond)
			continue
		}
		time.Sleep(10 * time.Millisecond)
	}
	entities, _ := target.entityStore.EntityListByAttribute(context.Background(), journalInstanceType, "workflow_id", target.workflow)
	for _, entity := range entities {
		state, _, _ := target.entityStore.AttributeGetString(context.Background(), entity.GetID(), "state")
		location, _, _ := target.entityStore.AttributeGetString(context.Background(), entity.GetID(), "location_node_id")
		if location == "del" && state == "timer" {
			t.Fatalf("instance %s still in timer state at delay node after reset consumed", entity.GetID())
		}
	}
}
