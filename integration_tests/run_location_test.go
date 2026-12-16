//go:build integration

package integrationtests

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dracory/nodebase"
	noderunner "github.com/dracory/noderunner"
	"github.com/dracory/nodestore"
)

// idleStopperNode is a minimal long-lived node: registering one makes the
// workflow hold its "running" lease (and therefore its pause gate) after
// activation instead of completing into the stopped state.
type idleStopperNode struct {
	*nodebase.BaseNode
}

func (n *idleStopperNode) Execute(_ context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	return input, nil
}

func (n *idleStopperNode) Activate(_ context.Context) error { return nil }
func (n *idleStopperNode) Stop() error                      { return nil }

func registerIdleStopper(t *testing.T, engine *noderunner.WorkflowEngine, nodeType string) {
	t.Helper()
	if err := engine.RegisterNodeType(nodeType, func(node nodestore.NodeInterface, _ nodebase.NodeHost) (nodebase.NodeExecutor, error) {
		return &idleStopperNode{BaseNode: nodebase.NewBaseNode(node)}, nil
	}); err != nil {
		t.Fatalf("register idle stopper: %v", err)
	}
}

// seedLocationRow writes one durable queue row directly against the store —
// the operator-seam equivalent of a backlog row waiting outside any live
// traversal's memory.
func seedLocationRow(t *testing.T, target *testDatabase, nodeID, payload string) *noderunner.DurableInboxItem {
	t.Helper()
	item := &noderunner.DurableInboxItem{
		WorkflowID: target.workflow,
		NodeID:     nodeID,
		Payload:    nodestore.NewMessage().SetPayload(payload),
		EnqueuedAt: time.Now().UTC(),
	}
	if err := target.store.SaveInboxItem(item); err != nil {
		t.Fatalf("seed location row: %v", err)
	}
	return item
}

func deployLocationFlow(t *testing.T, target *testDatabase, engine *noderunner.WorkflowEngine, extraNodes ...nodestore.NodeInterface) nodestore.WorkflowInterface {
	t.Helper()
	nodes := []nodestore.NodeInterface{
		nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
		nodestore.NewNode("mid", "junction").SetData(map[string]interface{}{}),
		nodestore.NewNode("rec", "traveller-rec").SetData(map[string]interface{}{}),
	}
	workflow := nodestore.NewWorkflow(target.workflow).
		SetID(target.workflow).
		SetNodes(append(nodes, extraNodes...)).
		SetEdges([]nodestore.EdgeInterface{
			nodestore.NewEdge("e1", "src", "mid"),
			nodestore.NewEdge("e2", "mid", "rec"),
		})
	if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("deploy: %v", err)
	}
	return workflow
}

// TestRunLocationOperatorLifecycle drives the engine's operator seam on a
// live workflow: hold parks a durable row, release admits it back to the
// running traversal, move relocates to a valid node, and delete removes it.
// Runs on both the legacy inbox entity type and traveller rows.
func TestRunLocationOperatorLifecycle(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		for _, traveller := range []bool{false, true} {
			traveller := traveller
			name := kind
			if traveller {
				name += "-traveller"
			}
			t.Run(name, func(t *testing.T) {
				target := openTestDatabase(t, kind)
				if traveller {
					target.store.SetTravellerExecution(true)
				}
				seen := &sync.Map{}
				hits := &atomic.Int64{}
				engine := noderunner.NewWorkflowEngine()
				engine.RunnerID = "runloc-" + name
				engine.DurableInboxStore = target.store
				if traveller {
					engine.SetTravellerExecution(true)
				}
				registerTravellerRecorder(t, engine, "traveller-rec", seen, hits)
				deployLocationFlow(t, target, engine)
				defer func() { _ = engine.StopWorkflow(target.workflow) }()
				ctx := context.Background()

				// Hold: the row persists, unclaimable and undelivered.
				held := seedLocationRow(t, target, "mid", "held-"+name)
				view, err := engine.ApplyRunLocationOperation(ctx, noderunner.RunLocationOperationRequest{
					WorkflowID: target.workflow, ItemID: held.ID,
					Operation: noderunner.RunLocationOperationHold, Operator: "tester",
				})
				if err != nil {
					t.Fatalf("hold: %v", err)
				}
				if view == nil || !view.Held {
					t.Fatalf("held view = %#v", view)
				}
				time.Sleep(300 * time.Millisecond)
				if _, ok := seen.Load("held-" + name); ok {
					t.Fatal("held row was delivered")
				}

				// Release: the durable row re-enters a live traversal and
				// delivers through mid -> rec.
				view, err = engine.ApplyRunLocationOperation(ctx, noderunner.RunLocationOperationRequest{
					WorkflowID: target.workflow, ItemID: held.ID,
					Operation: noderunner.RunLocationOperationRelease, Operator: "tester",
				})
				if err != nil {
					t.Fatalf("release: %v", err)
				}
				t.Logf("released view: %#v", view)
				deadline := time.Now().Add(10 * time.Second)
				for time.Now().Before(deadline) {
					if _, ok := seen.Load("held-" + name); ok {
						break
					}
					time.Sleep(50 * time.Millisecond)
				}
				if _, ok := seen.Load("held-" + name); !ok {
					_, _, events, _ := engine.GetWorkflowSnapshot(target.workflow, 0)
					for _, ev := range events[len(events)-min(10, len(events)):] {
						t.Logf("event: %s %s %s", ev.Level, ev.NodeID, ev.Message)
					}
					locs, _ := engine.RunLocations(ctx, target.workflow)
					t.Logf("locations now: %#v", locs)
					t.Fatal("released row was not delivered")
				}
				waitForQueueDrain(t, target, 20*time.Second)

				// Move: a seeded mid row relocates to rec and delivers.
				moved := seedLocationRow(t, target, "mid", "moved-"+name)
				view, err = engine.ApplyRunLocationOperation(ctx, noderunner.RunLocationOperationRequest{
					WorkflowID: target.workflow, ItemID: moved.ID,
					Operation: noderunner.RunLocationOperationMove, TargetNodeID: "rec", Operator: "tester",
				})
				if err != nil {
					t.Fatalf("move: %v", err)
				}
				if view == nil || view.NodeID != "rec" {
					t.Fatalf("moved view = %#v", view)
				}
				waitForQueueDrain(t, target, 20*time.Second)
				if _, ok := seen.Load("moved-" + name); !ok {
					t.Fatal("moved row was not delivered")
				}

				// Reject a move to a node absent from the running flow.
				badMove := seedLocationRow(t, target, "mid", "bad-"+name)
				if _, err := engine.ApplyRunLocationOperation(ctx, noderunner.RunLocationOperationRequest{
					WorkflowID: target.workflow, ItemID: badMove.ID,
					Operation: noderunner.RunLocationOperationMove, TargetNodeID: "ghost",
				}); err == nil {
					t.Fatal("move to unknown node succeeded")
				}

				// Delete: the row leaves the active queue.
				if _, err := engine.ApplyRunLocationOperation(ctx, noderunner.RunLocationOperationRequest{
					WorkflowID: target.workflow, ItemID: badMove.ID,
					Operation: noderunner.RunLocationOperationDelete, Operator: "tester",
				}); err != nil {
					t.Fatalf("delete: %v", err)
				}
				locations, err := engine.RunLocations(ctx, target.workflow)
				if err != nil {
					t.Fatalf("list locations: %v", err)
				}
				for _, loc := range locations {
					if loc.ID == badMove.ID {
						t.Fatal("deleted row still listed as a run location")
					}
				}
				if _, ok := seen.Load("bad-" + name); ok {
					t.Fatal("deleted row was delivered")
				}
			})
		}
	}
}

// TestRunLocationHeldAcrossRestart proves a held durable location survives
// a stop/deploy cycle untouched: the restart survivor pass must not drain
// it, and an explicit release afterwards delivers it.
func TestRunLocationHeldAcrossRestart(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			seen := &sync.Map{}
			hits := &atomic.Int64{}
			engine := noderunner.NewWorkflowEngine()
			engine.RunnerID = "runloc-restart-" + kind
			engine.DurableInboxStore = target.store
			registerTravellerRecorder(t, engine, "traveller-rec", seen, hits)
			workflow := deployLocationFlow(t, target, engine)
			ctx := context.Background()

			row := seedLocationRow(t, target, "mid", "restart-"+kind)
			if _, err := engine.ApplyRunLocationOperation(ctx, noderunner.RunLocationOperationRequest{
				WorkflowID: target.workflow, ItemID: row.ID,
				Operation: noderunner.RunLocationOperationHold, Operator: "tester",
			}); err != nil {
				t.Fatalf("hold: %v", err)
			}
			_ = engine.StopWorkflow(target.workflow)
			if _, err := engine.DeployWorkflow(ctx, workflow, nil); err != nil {
				t.Fatalf("redeploy: %v", err)
			}
			defer func() { _ = engine.StopWorkflow(target.workflow) }()

			time.Sleep(500 * time.Millisecond)
			if _, ok := seen.Load("restart-" + kind); ok {
				t.Fatal("held row drained on restart")
			}
			view, err := engine.RunLocation(ctx, target.workflow, row.ID)
			if err != nil || view == nil {
				t.Fatalf("held location missing after restart: %v", err)
			}
			if view.Status != "held" {
				t.Fatalf("post-restart status = %q, want held", view.Status)
			}
			if _, err := engine.ApplyRunLocationOperation(ctx, noderunner.RunLocationOperationRequest{
				WorkflowID: target.workflow, ItemID: row.ID,
				Operation: noderunner.RunLocationOperationRelease, Operator: "tester",
			}); err != nil {
				t.Fatalf("release after restart: %v", err)
			}
			waitForQueueDrain(t, target, 20*time.Second)
			if _, ok := seen.Load("restart-" + kind); !ok {
				t.Fatal("released row did not deliver after restart")
			}
		})
	}
}

// TestRunLocationStagingSurface proves the operator seam respects the
// staging-surface vocabulary: a released row aimed at a queue,
// checkpoint, or the built-in problem queue is NOT admitted into live
// traversal memory by the engine — each surface's own owner adopts it.
// Operators move durable work to the surface; they never bypass it.
func TestRunLocationStagingSurface(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			seen := &sync.Map{}
			hits := &atomic.Int64{}
			engine := noderunner.NewWorkflowEngine()
			engine.RunnerID = "runloc-stage-" + kind
			engine.DurableInboxStore = target.store
			registerTravellerRecorder(t, engine, "traveller-rec", seen, hits)
			workflow := deployLocationFlow(t, target, engine,
				// A held queue: adopted rows accumulate in the queue's
				// own buffer instead of flowing downstream.
				nodestore.NewNode("q", "queue").SetData(map[string]interface{}{"hold": true}),
				nodestore.NewNode("cp", "checkpoint").SetData(map[string]interface{}{}))
			ctx := context.Background()

			mustHold := func(id string) {
				if _, err := engine.ApplyRunLocationOperation(ctx, noderunner.RunLocationOperationRequest{
					WorkflowID: target.workflow, ItemID: id,
					Operation: noderunner.RunLocationOperationHold, Operator: "tester",
				}); err != nil {
					t.Fatalf("hold %s: %v", id, err)
				}
			}
			mustRelease := func(id string) {
				if _, err := engine.ApplyRunLocationOperation(ctx, noderunner.RunLocationOperationRequest{
					WorkflowID: target.workflow, ItemID: id,
					Operation: noderunner.RunLocationOperationRelease, Operator: "tester",
				}); err != nil {
					t.Fatalf("release %s: %v", id, err)
				}
			}

			// Queue surface: a live release is skipped by the engine's
			// admission (the queue owner adopts via its own arm) — the
			// row stays a durable pending location, never delivered.
			qRow := seedLocationRow(t, target, "q", "stage-queue-"+kind)
			mustHold(qRow.ID)
			mustRelease(qRow.ID)
			time.Sleep(400 * time.Millisecond)
			if _, ok := seen.Load("stage-queue-" + kind); ok {
				t.Fatal("queue-targeted row bypassed the queue and delivered")
			}
			loc, _ := engine.RunLocation(ctx, target.workflow, qRow.ID)
			if loc == nil || loc.Status != "pending" {
				t.Fatalf("queue-targeted row must stay durable pending: %#v", loc)
			}

			// Checkpoint surface: same durable-staging contract.
			cpRow := seedLocationRow(t, target, "cp", "stage-cp-"+kind)
			mustHold(cpRow.ID)
			mustRelease(cpRow.ID)
			time.Sleep(300 * time.Millisecond)
			if _, ok := seen.Load("stage-cp-" + kind); ok {
				t.Fatal("checkpoint-targeted row bypassed the checkpoint and delivered")
			}
			if loc, _ := engine.RunLocation(ctx, target.workflow, cpRow.ID); loc == nil {
				t.Fatal("checkpoint-targeted row vanished instead of staging")
			}

			// Problem-queue surface: released row stays parked at the
			// system queue — the engine must not route it anywhere.
			pqRow := seedLocationRow(t, target, noderunner.ProblemQueueAutoNodeID, "stage-pq-"+kind)
			mustHold(pqRow.ID)
			mustRelease(pqRow.ID)
			time.Sleep(300 * time.Millisecond)
			if _, ok := seen.Load("stage-pq-" + kind); ok {
				t.Fatal("problem-queue row was delivered to a node")
			}
			if loc, _ := engine.RunLocation(ctx, target.workflow, pqRow.ID); loc == nil || loc.NodeID != noderunner.ProblemQueueAutoNodeID {
				t.Fatalf("problem-queue row moved or vanished: %#v", loc)
			}

			// Adoption happens at the surface owner's arm: after a
			// stop/redeploy the queue's arm recovers the durable row
			// into its own held buffer — visible to operators, still
			// never delivered downstream.
			_ = engine.StopWorkflow(target.workflow)
			if _, err := engine.DeployWorkflow(ctx, workflow, nil); err != nil {
				t.Fatalf("redeploy: %v", err)
			}
			defer func() { _ = engine.StopWorkflow(target.workflow) }()
			deadline := time.Now().Add(10 * time.Second)
			var qCount int
			for time.Now().Before(deadline) {
				if h, ok := engine.QueueHandle(target.workflow, "q"); ok {
					if qCount = h.Count(); qCount == 1 {
						break
					}
				}
				time.Sleep(50 * time.Millisecond)
			}
			if qCount != 1 {
				t.Fatalf("queue arm did not adopt the durable row (count %d)", qCount)
			}
			time.Sleep(200 * time.Millisecond)
			if _, ok := seen.Load("stage-queue-" + kind); ok {
				t.Fatal("held queue delivered an adopted row downstream")
			}
		})
	}
}

// TestRunLocationReleaseWhilePaused proves pause gates operator admission:
// a released row is tracked in the durable pause backlog and only flows on
// resume.
func TestRunLocationReleaseWhilePaused(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			seen := &sync.Map{}
			hits := &atomic.Int64{}
			engine := noderunner.NewWorkflowEngine()
			engine.RunnerID = "runloc-pause-" + kind
			engine.DurableInboxStore = target.store
			registerTravellerRecorder(t, engine, "traveller-rec", seen, hits)
			registerIdleStopper(t, engine, "idle-stopper")
			deployLocationFlow(t, target, engine,
				nodestore.NewNode("idle", "idle-stopper").SetData(map[string]interface{}{}))
			defer func() { _ = engine.StopWorkflow(target.workflow) }()
			ctx := context.Background()

			row := seedLocationRow(t, target, "mid", "paused-"+kind)
			if _, err := engine.ApplyRunLocationOperation(ctx, noderunner.RunLocationOperationRequest{
				WorkflowID: target.workflow, ItemID: row.ID,
				Operation: noderunner.RunLocationOperationHold, Operator: "tester",
			}); err != nil {
				t.Fatalf("hold: %v", err)
			}
			if err := engine.PauseWorkflow(target.workflow); err != nil {
				t.Fatalf("pause: %v", err)
			}
			if _, err := engine.ApplyRunLocationOperation(ctx, noderunner.RunLocationOperationRequest{
				WorkflowID: target.workflow, ItemID: row.ID,
				Operation: noderunner.RunLocationOperationRelease, Operator: "tester",
			}); err != nil {
				t.Fatalf("release while paused: %v", err)
			}
			time.Sleep(300 * time.Millisecond)
			if _, ok := seen.Load("paused-" + kind); ok {
				t.Fatal("released row drained while paused")
			}
			if err := engine.ResumeWorkflow(target.workflow); err != nil {
				t.Fatalf("resume: %v", err)
			}
			waitForQueueDrain(t, target, 20*time.Second)
			if _, ok := seen.Load("paused-" + kind); !ok {
				t.Fatal("pause-backlog row did not drain on resume")
			}
		})
	}
}
