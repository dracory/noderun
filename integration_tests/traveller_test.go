//go:build integration

package integrationtests

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dracory/nodebase"
	_ "github.com/dracory/nodebase/builtin"
	noderunner "github.com/dracory/noderunner"
	"github.com/dracory/nodestore"
)

// Traveller-row assertions read the journal-instance entities that carry
// the authoritative queue attributes under Phase-2 traveller execution.
// They mirror loadInboxRowStates/countInboxRows for the legacy entity type.

const travellerQueueStatusAttr = "queue_status"

// loadTravellerRowStates lists journal-instance queue rows for the workflow:
// entities whose queue_status attribute is non-empty, normalized to
// "pending"/"claimed" exactly like loadInboxRowStates.
func loadTravellerRowStates(target *testDatabase, status string) ([]inboxRowState, error) {
	entities, err := target.entityStore.EntityListByAttribute(context.Background(), journalInstanceType, "workflow_id", target.workflow)
	if err != nil {
		return nil, err
	}
	rows := []inboxRowState{}
	for _, entity := range entities {
		attrs, err := entityAttributesMap(target, entity.ID())
		if err != nil {
			return nil, err
		}
		raw := attrs[travellerQueueStatusAttr]
		if raw == "" {
			continue // not a queue row — journal history only
		}
		sequence, _ := strconv.ParseInt(attrs["queue_seq_ms"], 10, 64)
		normalized, claimedBy, _, _ := parseIntegrationInboxClaim(raw)
		row := inboxRowState{
			ID:        entity.ID(),
			Sequence:  sequence,
			NodeID:    attrs["location_node_id"],
			Status:    normalized,
			ClaimedBy: claimedBy,
		}
		var envelope struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal([]byte(attrs["queue_payload"]), &envelope); err == nil {
			row.MessageID = envelope.ID
		}
		if status == "" || row.Status == status {
			rows = append(rows, row)
		}
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Sequence == rows[j].Sequence {
			return rows[i].ID < rows[j].ID
		}
		return rows[i].Sequence < rows[j].Sequence
	})
	return rows, nil
}

func countTravellerQueueRows(target *testDatabase) (int, error) {
	rows, err := loadTravellerRowStates(target, "")
	if err != nil {
		return 0, err
	}
	return len(rows), nil
}

// waitForQueueDrain waits until neither entity type holds claimable queue
// rows — the mixed-drain completion signal for the cutover window.
func waitForQueueDrain(t *testing.T, target *testDatabase, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		legacy, err := countInboxRows(target, "")
		if err != nil {
			t.Fatalf("count legacy rows: %v", err)
		}
		traveller, err := countTravellerQueueRows(target)
		if err != nil {
			t.Fatalf("count traveller rows: %v", err)
		}
		if legacy == 0 && traveller == 0 {
			time.Sleep(150 * time.Millisecond) // last committed slice settles
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	legacy, _ := countInboxRows(target, "")
	traveller, _ := countTravellerQueueRows(target)
	t.Fatalf("queue drain timed out on %s: legacy rows=%d traveller rows=%d", target.name, legacy, traveller)
}

// travellerRecorderNode is the traveller-path delivery counter: every
// execution records the envelope ID so tests can verify exactly which
// messages arrived.
type travellerRecorderNode struct {
	*nodebase.BaseNode
	seen *sync.Map
	hits *atomic.Int64
}

func (n *travellerRecorderNode) Execute(_ context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	if input == nil {
		return nil, nil
	}
	n.hits.Add(1)
	// Clones carry fresh envelope IDs per hop — the payload is the stable
	// signal for "this message was delivered".
	payload, _ := input.GetPayload().(string)
	n.seen.Store(payload, true)
	return nil, nil
}

func registerTravellerRecorder(t *testing.T, engine *noderunner.WorkflowEngine, nodeType string, seen *sync.Map, hits *atomic.Int64) {
	t.Helper()
	if err := engine.RegisterNodeType(nodeType, func(node nodestore.NodeInterface, _ nodebase.NodeHost) (nodebase.NodeExecutor, error) {
		return &travellerRecorderNode{BaseNode: nodebase.NewBaseNode(node), seen: seen, hits: hits}, nil
	}); err != nil {
		t.Fatalf("register recorder: %v", err)
	}
}

// TestTravellerConcurrentClaimMultiRunner runs the multi-runner CAS claim
// matrix entirely on traveller rows: seeds become journal-instance queue
// rows, claims use the same contract, and zero legacy inbox entities are
// ever written.
func TestTravellerConcurrentClaimMultiRunner(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			target.store.SetTravellerExecution(true)
			const total = 300
			nodes := []string{"node-a", "node-b", "node-c"}
			expectedIDs := seedInboxMessages(t, target, total, nodes, kind+"-traveller-concurrent")
			log := newProcessingLog()

			runnerErrors := runWorkerGroup(4, "traveller-runner", target, log, total, 30*time.Second, 2*time.Millisecond, 0, 60*time.Second)
			for _, err := range runnerErrors {
				if err != nil {
					t.Fatalf("traveller concurrent runner failed: %v", err)
				}
			}

			summary := log.summary()
			violations := log.overlapViolations()
			missing := log.missingCompleted(expectedIDs)
			remaining, err := countTravellerQueueRows(target)
			if err != nil {
				t.Fatalf("count traveller rows: %v", err)
			}
			legacy, err := countInboxRows(target, "")
			if err != nil {
				t.Fatalf("count legacy rows: %v", err)
			}
			if len(violations) != 0 {
				t.Fatalf("overlap violations (%d): %s", len(violations), firstViolations(violations, 3))
			}
			if len(missing) != 0 {
				t.Fatalf("traveller messages lost: %d of %d (first: %v)", len(missing), total, firstStrings(missing, 5))
			}
			if summary.duplicates != 0 {
				t.Fatalf("unexpected duplicate traveller deliveries: %d", summary.duplicates)
			}
			if summary.uniqueAcked != total {
				t.Fatalf("acked traveller messages = %d, want %d", summary.uniqueAcked, total)
			}
			if remaining != 0 {
				t.Fatalf("traveller queue rows remaining after drain: %d", remaining)
			}
			if legacy != 0 {
				t.Fatalf("legacy inbox entities written on the traveller path: %d", legacy)
			}
			t.Logf("traveller concurrent-claim %s: messages=%d runners=4 uniqueAcked=%d violations=0 legacyRows=0", kind, total, summary.uniqueAcked)
		})
	}
}

// TestTravellerCutoverFlagSwitch proves the approved flag-switched drain
// cutover on the real engine: rows admitted before the flip complete under
// the legacy claim path, and work dispatched after the flip flows through
// journal-instance traveller rows — with no message lost or double-written.
func TestTravellerCutoverFlagSwitch(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			seen := &sync.Map{}
			hits := &atomic.Int64{}

			// Two in-flight legacy rows survive from "before the deploy":
			// seeded straight into the store while the flag is OFF.
			legacySeeds := []string{"legacy-1-" + kind, "legacy-2-" + kind}
			for _, payload := range legacySeeds {
				item := &noderunner.DurableInboxItem{
					WorkflowID: target.workflow,
					NodeID:     "mid",
					Payload:    nodestore.NewMessage().SetPayload(payload),
					EnqueuedAt: time.Now().UTC(),
				}
				if err := target.store.SaveInboxItem(item); err != nil {
					t.Fatalf("seed legacy row: %v", err)
				}
			}

			engine := noderunner.NewWorkflowEngine()
			engine.RunnerID = "traveller-cutover-" + kind
			engine.DurableInboxStore = target.store
			// Journal disabled: with the flag OFF nothing may write
			// journal-instance entities at all — a clean discriminator for
			// which path carried each delivery.
			registerTravellerRecorder(t, engine, "traveller-rec", seen, hits)
			workflow := nodestore.NewWorkflow(target.workflow).
				SetID(target.workflow).
				SetNodes([]nodestore.NodeInterface{
					nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
					nodestore.NewNode("mid", "junction").SetData(map[string]interface{}{}),
					nodestore.NewNode("rec", "traveller-rec").SetData(map[string]interface{}{}),
				}).
				SetEdges([]nodestore.EdgeInterface{
					nodestore.NewEdge("e1", "src", "mid"),
					nodestore.NewEdge("e2", "mid", "rec"),
				})
			if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
				t.Fatalf("deploy: %v", err)
			}
			defer func() { _ = engine.StopWorkflow(target.workflow) }()

			// The seeded legacy rows drain under the old path at deploy.
			if _, err := waitForInboxRowCount(target, 0, 20*time.Second); err != nil {
				t.Fatalf("legacy in-flight rows did not drain: %v", err)
			}
			for _, payload := range legacySeeds {
				if _, ok := seen.Load(payload); !ok {
					t.Fatalf("in-flight legacy row %q was not delivered before the flip", payload)
				}
			}
			if got := journalCount(t, target, journalInstanceType, nil); got != 0 {
				t.Fatalf("journal instances written while the flag was OFF: %d", got)
			}

			// Flip mid-run: the store switch takes effect immediately for
			// new saves; the engine flag routes new traversal views too.
			engine.SetTravellerExecution(true)
			if !engine.TravellerExecution() {
				t.Fatal("engine flag did not latch ON")
			}
			newPayload := "post-flip-" + kind
			engine.ExecuteDownstream(context.Background(), target.workflow, "src", workflow,
				nodestore.NewMessage().SetPayload(newPayload), nil)

			waitForQueueDrain(t, target, 20*time.Second)
			if _, ok := seen.Load(newPayload); !ok {
				t.Fatalf("post-flip message %q was not delivered through the traveller path", newPayload)
			}
			if got := hits.Load(); got != 3 {
				t.Fatalf("recorder executions = %d, want 3 (2 legacy + 1 traveller)", got)
			}
			if got := journalCount(t, target, journalInstanceType, nil); got != 1 {
				t.Fatalf("traveller instances = %d, want 1 (one logical instance relocated across hops)", got)
			}
			if got := countInboxRowsMustZero(t, target); got != 0 {
				t.Fatalf("legacy inbox entities after cutover: %d", got)
			}
			// The traveller entity survives as the journal read-model: state
			// terminal, delivery fields cleared.
			travellers, err := target.entityStore.EntityListByAttribute(context.Background(), journalInstanceType, "workflow_id", target.workflow)
			if err != nil {
				t.Fatalf("list travellers: %v", err)
			}
			if len(travellers) != 1 {
				t.Fatalf("traveller entities = %d, want 1", len(travellers))
			}
			attrs, err := entityAttributesMap(target, travellers[0].ID())
			if err != nil {
				t.Fatalf("read traveller attrs: %v", err)
			}
			if attrs["state"] != "completed" {
				t.Fatalf("traveller state = %q, want completed", attrs["state"])
			}
			if attrs[travellerQueueStatusAttr] != "" || attrs["queue_payload"] != "" {
				t.Fatalf("traveller queue fields not cleared after drain: %v", attrs)
			}
			t.Logf("cutover %s: 2 legacy rows drained pre-flip, 1 traveller row delivered post-flip, instances=1 state=completed", kind)
		})
	}
}

func countInboxRowsMustZero(t *testing.T, target *testDatabase) int {
	t.Helper()
	count, err := countInboxRows(target, "")
	if err != nil {
		t.Fatalf("count legacy rows: %v", err)
	}
	return count
}

// TestTravellerFreezeAndResumeMultiRunner reruns the freeze/resume matrix
// on traveller rows: crash-time claims park on journal-instance queue rows,
// lease expiry reopens them, and replacement runners drain them with zero
// loss and zero unexpected duplicates.
func TestTravellerFreezeAndResumeMultiRunner(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			target.store.SetTravellerExecution(true)
			const total = 300
			nodes := []string{"node-a", "node-b", "node-c"}
			expectedIDs := seedInboxMessages(t, target, total, nodes, kind+"-traveller-freeze")
			log := newProcessingLog()

			crashRunners := []string{"traveller-crash-0", "traveller-crash-1", "traveller-crash-2", "traveller-crash-3"}
			crashController := newFreezeController(log, crashRunners, freezeWarmupRuns)
			defer crashController.releaseAll()

			crashEngines := make([]*noderunner.WorkflowEngine, 0, len(crashRunners))
			for _, runnerID := range crashRunners {
				engine, _ := bootFreezeEngine(t, target, runnerID, crashController, true)
				crashEngines = append(crashEngines, engine)
			}
			if err := crashController.waitAllBlocked(30 * time.Second); err != nil {
				t.Fatalf("traveller crash runners did not reach the claim gap: %v", err)
			}

			// Complete the 4-runners × 3-nodes claim matrix on traveller rows.
			realRows, err := loadTravellerRowStates(target, "claimed")
			if err != nil {
				t.Fatalf("load claimed traveller rows: %v", err)
			}
			if len(realRows) != len(crashRunners) {
				t.Fatalf("engine-generated traveller claims = %d, want %d", len(realRows), len(crashRunners))
			}
			covered := map[string]bool{}
			for _, row := range realRows {
				covered[runnerNodeKey(row.ClaimedBy, row.NodeID)] = true
			}
			pendingRows, err := loadTravellerRowStates(target, "pending")
			if err != nil {
				t.Fatalf("load pending traveller rows: %v", err)
			}
			used := map[int64]bool{}
			for _, runnerID := range crashRunners {
				for _, nodeID := range nodes {
					if covered[runnerNodeKey(runnerID, nodeID)] {
						continue
					}
					var selected *inboxRowState
					for i := range pendingRows {
						row := &pendingRows[i]
						if row.NodeID == nodeID && !used[row.Sequence] {
							selected = row
							break
						}
					}
					if selected == nil {
						t.Fatalf("no pending traveller row for runner %s node %s", runnerID, nodeID)
					}
					claimed, err := target.store.ClaimInboxItem(target.workflow, selected.ID, runnerID, freezeClaimTTL)
					if err != nil || !claimed {
						t.Fatalf("arrange traveller claim seq %d: %v claimed=%v", selected.Sequence, err, claimed)
					}
					used[selected.Sequence] = true
				}
			}

			for _, engine := range crashEngines {
				_ = engine.StopWorkflow(target.workflow)
			}
			crashTime := time.Now()

			claimedRows, err := loadTravellerRowStates(target, "claimed")
			if err != nil {
				t.Fatalf("load claimed traveller rows after crash: %v", err)
			}
			if len(claimedRows) != len(crashRunners)*len(nodes) {
				t.Fatalf("claimed traveller rows at crash = %d, want %d", len(claimedRows), len(crashRunners)*len(nodes))
			}
			assertClaimMatrix(t, claimedRows, crashRunners, nodes)
			crashMessageIDs := make([]string, 0, len(claimedRows))
			crashMessageSet := map[string]bool{}
			for _, row := range claimedRows {
				if row.MessageID == "" {
					t.Fatalf("claimed traveller row seq %d has no decodable message ID", row.Sequence)
				}
				crashMessageIDs = append(crashMessageIDs, row.MessageID)
				crashMessageSet[row.MessageID] = true
			}

			// Claims reopen only after the embedded lease expires.
			time.Sleep(freezeClaimTTL + 300*time.Millisecond)

			resumeRunners := []string{"traveller-resume-0", "traveller-resume-1", "traveller-resume-2", "traveller-resume-3"}
			resumeController := newFreezeController(log, resumeRunners, int(^uint(0)>>1))
			resumeEngines := make([]*noderunner.WorkflowEngine, 0, len(resumeRunners))
			for _, runnerID := range resumeRunners {
				engine, _ := bootFreezeEngine(t, target, runnerID, resumeController, false)
				resumeEngines = append(resumeEngines, engine)
			}
			waitForQueueDrain(t, target, 60*time.Second)
			for _, engine := range resumeEngines {
				_ = engine.StopWorkflow(target.workflow)
			}

			violations := log.overlapViolations()
			missing := log.missingCompleted(expectedIDs)
			recoveredCount := log.completedAfterCount(crashMessageIDs, crashTime)
			completedCounts := log.completedCounts()
			expectedCrashDuplicates := 0
			unexpectedDuplicates := []string{}
			for messageID, count := range completedCounts {
				if count <= 1 {
					continue
				}
				if crashMessageSet[messageID] {
					expectedCrashDuplicates += count - 1
					continue
				}
				unexpectedDuplicates = append(unexpectedDuplicates, fmt.Sprintf("%s(x%d)", messageID, count))
			}

			if len(violations) != 0 {
				t.Fatalf("overlap violations (%d): %s", len(violations), firstViolations(violations, 3))
			}
			if len(missing) != 0 {
				t.Fatalf("traveller message loss after freeze/resume: %d of %d (first: %v)", len(missing), total, firstStrings(missing, 5))
			}
			if recoveredCount != len(claimedRows) {
				t.Fatalf("recovered crash claims = %d, want %d", recoveredCount, len(claimedRows))
			}
			if len(unexpectedDuplicates) != 0 {
				t.Fatalf("duplicate completions outside the claimed-at-crash set: %v", firstStrings(unexpectedDuplicates, 5))
			}
			legacy, err := countInboxRows(target, "")
			if err != nil || legacy != 0 {
				t.Fatalf("legacy inbox entities on the traveller path: %d err=%v", legacy, err)
			}
			t.Logf("traveller freeze-resume %s: messages=%d claimedAtCrash=%d recovered=%d loss=0 unexpectedDuplicates=0 violations=0",
				kind, total, len(claimedRows), recoveredCount)
		})
	}
}

// TestTravellerFanOutJoinLineage proves fan-in on the traveller path: the
// join consumes traveller rows parked by the aggregating node and emits a
// fresh instance carrying join-input lineage edges from every parent.
func TestTravellerFanOutJoinLineage(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			target.store.SetTravellerExecution(true)
			controller := &journalJoinController{}
			engine := noderunner.NewWorkflowEngine()
			engine.RunnerID = "traveller-join-" + kind
			engine.DurableInboxStore = target.store
			engine.TravelJournal = noderunner.JournalOptions{Enabled: true, EventTier: noderunner.JournalEventLifecycle}
			if err := engine.RegisterNodeType(journalIntegrationJoinType, func(node nodestore.NodeInterface, _ nodebase.NodeHost) (nodebase.NodeExecutor, error) {
				return &journalJoinNode{BaseNode: nodebase.NewBaseNode(node), controller: controller}, nil
			}); err != nil {
				t.Fatalf("register join on %s: %v", kind, err)
			}
			workflow := nodestore.NewWorkflow(target.workflow).
				SetID(target.workflow).
				SetNodes([]nodestore.NodeInterface{
					nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
					nodestore.NewNode("fan", "junction").SetData(map[string]interface{}{}),
					nodestore.NewNode("a", "junction").SetData(map[string]interface{}{}),
					nodestore.NewNode("b", "junction").SetData(map[string]interface{}{}),
					nodestore.NewNode("join", journalIntegrationJoinType).SetData(map[string]interface{}{}),
					nodestore.NewNode("sink", "debug").SetData(map[string]interface{}{}),
				}).
				SetEdges([]nodestore.EdgeInterface{
					nodestore.NewEdge("src-fan", "src", "fan"),
					nodestore.NewEdge("fan-a", "fan", "a"),
					nodestore.NewEdge("fan-b", "fan", "b"),
					nodestore.NewEdge("a-join", "a", "join"),
					nodestore.NewEdge("b-join", "b", "join"),
					nodestore.NewEdge("join-sink", "join", "sink"),
				})
			if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
				t.Fatalf("deploy on %s: %v", kind, err)
			}
			defer func() { _ = engine.StopWorkflow(target.workflow) }()
			engine.ExecuteDownstream(context.Background(), target.workflow, "src", workflow,
				nodestore.NewMessage().SetPayload("root"), nil)

			waitForQueueDrain(t, target, 20*time.Second)
			if controller.seen.Load() != 2 {
				t.Fatalf("%s: join consumed %d inputs, want 2", kind, controller.seen.Load())
			}
			if got := journalCount(t, target, journalInstanceType, nil); got != 4 {
				t.Fatalf("%s: instances = %d, want root + 2 fan-out children + joined child = 4", kind, got)
			}
			if got := journalCount(t, target, journalEdgeType, map[string]string{"edge_type": "join-input"}); got != 2 {
				t.Fatalf("%s: join-input edges = %d, want 2", kind, got)
			}
			if got := countInboxRowsMustZero(t, target); got != 0 {
				t.Fatalf("%s: legacy inbox entities on the traveller path: %d", kind, got)
			}
			if got, err := countTravellerQueueRows(target); err != nil || got != 0 {
				t.Fatalf("%s: traveller queue rows after drain: %d err=%v", kind, got, err)
			}
			t.Logf("traveller join %s: join saw 2 inputs, instances=4, join-input edges=2, rows drained", kind)
		})
	}
}

// TestTravellerMidSliceFailureAtomicity proves write-set atomicity on the
// traveller path: an injected flush failure mid-slice leaves no stuck
// claims, no downstream queue rows, and no orphan instance at the sink —
// the source traveller row stays claimable for the retry.
func TestTravellerMidSliceFailureAtomicity(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			// Traveller slices never create noderun_inbox_item entities;
			// the injected flush failure must target the instance create.
			target.store = nodestore.NewEntityInboxStore(newFailNthEntityCreateStore(target.entityStore, journalInstanceType, 2, -1), target.sqlDB, target.dialect)
			target.store.SetTravellerExecution(true)
			controller := &journalFailController{}
			engine := noderunner.NewWorkflowEngine()
			engine.RunnerID = "traveller-fail-" + kind
			engine.DurableInboxStore = target.store
			engine.TravelJournal = noderunner.JournalOptions{Enabled: true, EventTier: noderunner.JournalEventLifecycle}
			if err := engine.RegisterNodeType(journalFailType, func(node nodestore.NodeInterface, _ nodebase.NodeHost) (nodebase.NodeExecutor, error) {
				return &journalFailNode{BaseNode: nodebase.NewBaseNode(node), controller: controller}, nil
			}); err != nil {
				t.Fatalf("register fail node on %s: %v", kind, err)
			}
			workflow := nodestore.NewWorkflow(target.workflow).
				SetID(target.workflow).
				SetNodes([]nodestore.NodeInterface{
					nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
					nodestore.NewNode("prod", journalFailType).SetData(map[string]interface{}{}),
					nodestore.NewNode("sink", "debug").SetData(map[string]interface{}{}),
				}).
				SetEdges([]nodestore.EdgeInterface{
					nodestore.NewEdge("e1", "src", "prod"),
					nodestore.NewEdge("e2", "prod", "sink"),
				})
			if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
				t.Fatalf("deploy on %s: %v", kind, err)
			}
			defer func() { _ = engine.StopWorkflow(target.workflow) }()
			go engine.ExecuteDownstream(context.Background(), target.workflow, "src", workflow,
				nodestore.NewMessage().SetPayload("payload"), nil)

			waitForCondition(t, 15*time.Second, "several rolled-back traveller slices", func() bool {
				return controller.attempts.Load() >= 2
			})
			time.Sleep(300 * time.Millisecond)

			if got := journalCount(t, target, journalInstanceType, map[string]string{"location_node_id": "sink"}); got != 0 {
				t.Fatalf("%s: rolled-back traveller slices left %d instance entities at sink", kind, got)
			}
			if got := journalCount(t, target, journalEventType, map[string]string{"to_node_id": "sink"}); got != 0 {
				t.Fatalf("%s: rolled-back slices left %d events at sink", kind, got)
			}
			if got := journalOrphanEdgeCount(t, target); got != 0 {
				t.Fatalf("%s: rolled-back slices left %d orphan lineage edges", kind, got)
			}
			released := journalCount(t, target, journalEventType, map[string]string{"event_type": "released"})
			if released < 1 {
				t.Fatalf("%s: rolled-back traveller claims must leave released receipts, got %d", kind, released)
			}
			// The source traveller row must still exist and be claimable —
			// nothing was lost or stuck deleted mid-flight.
			entities, err := target.entityStore.EntityListByAttribute(context.Background(), journalInstanceType, "workflow_id", target.workflow)
			if err != nil {
				t.Fatalf("list travellers: %v", err)
			}
			if len(entities) == 0 {
				t.Fatalf("%s: source traveller row vanished during rolled-back retries", kind)
			}
			for _, entity := range entities {
				attrs, err := entityAttributesMap(target, entity.ID())
				if err != nil {
					t.Fatalf("read traveller attrs: %v", err)
				}
				raw := attrs[travellerQueueStatusAttr]
				if raw != "" && !strings.HasPrefix(raw, "claimed|") && raw != "pending" {
					t.Fatalf("%s: traveller row %s in corrupt queue status %q", kind, entity.ID(), raw)
				}
			}
			if got := countInboxRowsMustZero(t, target); got != 0 {
				t.Fatalf("%s: legacy inbox entities on the traveller path: %d", kind, got)
			}
			t.Logf("traveller rollback %s: attempts=%d sinkOrphans=0 released=%d sourceRows=%d", kind, controller.attempts.Load(), released, len(entities))
		})
	}
}

// dumpWorkflowEvents logs the engine's workflow event journal — the
// first diagnostic when a traveller slice vanishes.
func dumpWorkflowEvents(t *testing.T, engine *noderunner.WorkflowEngine, workflowID string) {
	t.Helper()
	_, _, events, _ := engine.GetWorkflowSnapshot(workflowID, 0)
	for _, ev := range events {
		t.Logf("event %s %s %s: %s", ev.Level, ev.NodeID, ev.NodeName, ev.Message)
	}
}

// waitForTravellerRowState polls until exactly one traveller queue row sits
// at the given node with the given normalized status ("" = any).
func waitForTravellerRowState(t *testing.T, target *testDatabase, nodeID, status string, timeout time.Duration) inboxRowState {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		rows, err := loadTravellerRowStates(target, status)
		if err != nil {
			t.Fatalf("load traveller rows: %v", err)
		}
		if len(rows) == 1 && rows[0].NodeID == nodeID {
			return rows[0]
		}
		time.Sleep(50 * time.Millisecond)
	}
	rows, _ := loadTravellerRowStates(target, status)
	t.Fatalf("no traveller row at node %q with status %q within %s (rows=%v)", nodeID, status, timeout, rows)
	return inboxRowState{}
}

// heldQueueHandle resolves the concrete *noderunner.Queue behind the
// executor-facing QueueContract so the test can drive the inspection
// surface (Count/SetHold/Items).
func heldQueueHandle(t *testing.T, engine *noderunner.WorkflowEngine, node nodestore.NodeInterface) *noderunner.Queue {
	t.Helper()
	contract, err := engine.EnsureQueue(node, false, nil)
	if err != nil {
		t.Fatalf("ensure queue: %v", err)
	}
	q, ok := contract.(*noderunner.Queue)
	if !ok {
		t.Fatalf("queue contract is %T, want *noderunner.Queue", contract)
	}
	return q
}

func waitForQueueCount(t *testing.T, q *noderunner.Queue, want int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if q.Count() == want {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("queue count = %d, want %d within %s", q.Count(), want, timeout)
}

// TestTravellerHeldQueueStaysDurable is the restart-safe held-queue
// regression required by the Phase-2 review: a queue node's staged
// traveller must remain a queued authoritative row at the staging node
// until its own drainer releases it — the generic slice ack must not
// clear it, a restart must re-adopt it, and release must relocate it
// without deleting the already-moved downstream row.
func TestTravellerHeldQueueStaysDurable(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			target.store.SetTravellerExecution(true)
			seen := &sync.Map{}
			hits := &atomic.Int64{}

			engine := noderunner.NewWorkflowEngine()
			engine.RunnerID = "traveller-held-" + kind
			engine.DurableInboxStore = target.store
			engine.SetTravellerExecution(true)
			registerTravellerRecorder(t, engine, "traveller-rec", seen, hits)

			queueNode := nodestore.NewNode("q", "queue").SetData(map[string]interface{}{"hold": true})
			workflow := nodestore.NewWorkflow(target.workflow).
				SetID(target.workflow).
				SetNodes([]nodestore.NodeInterface{
					nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
					queueNode,
					nodestore.NewNode("rec", "traveller-rec").SetData(map[string]interface{}{}),
				}).
				SetEdges([]nodestore.EdgeInterface{
					nodestore.NewEdge("e1", "src", "q"),
					nodestore.NewEdge("e2", "q", "rec"),
				})
			if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
				t.Fatalf("deploy: %v", err)
			}
			defer func() { _ = engine.StopWorkflow(target.workflow) }()
			defer dumpWorkflowEvents(t, engine, target.workflow)

			payload := "held-" + kind
			engine.ExecuteDownstream(context.Background(), target.workflow, "src", workflow,
				nodestore.NewMessage().SetPayload(payload), nil)

			// The consumed traveller must remain a queued authoritative
			// row at the staging node — the generic slice ack must not
			// clear queue_status or mark the instance completed.
			row := waitForTravellerRowState(t, target, "q", "pending", 20*time.Second)
			attrs, err := entityAttributesMap(target, row.ID)
			if err != nil {
				t.Fatalf("read held traveller attrs: %v", err)
			}
			if attrs["state"] != "queued" {
				t.Fatalf("held traveller state = %q, want queued", attrs["state"])
			}
			if attrs["queue_payload"] == "" {
				t.Fatal("held traveller lost its delivery envelope")
			}
			// The generic inbox loader still sees the row as claimable —
			// the queue's own recovery depends on that visibility.
			inboxRows, err := target.store.LoadInbox(target.workflow)
			if err != nil {
				t.Fatalf("LoadInbox: %v", err)
			}
			if len(inboxRows) != 1 || inboxRows[0].NodeID != "q" {
				t.Fatalf("LoadInbox rows = %+v, want exactly the staged row at q", inboxRows)
			}

			// Restart: stop + redeploy must re-arm the drainer and re-adopt
			// the same durable row — memory-only staging would lose it.
			if err := engine.StopWorkflow(target.workflow); err != nil {
				t.Fatalf("stop: %v", err)
			}
			if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
				t.Fatalf("redeploy: %v", err)
			}
			q := heldQueueHandle(t, engine, queueNode)
			waitForQueueCount(t, q, 1, 20*time.Second)
			if got := waitForTravellerRowState(t, target, "q", "pending", 5*time.Second).ID; got != row.ID {
				t.Fatalf("staged traveller row changed identity across restart: %s -> %s", row.ID, got)
			}
			if n := q.Count(); n != 1 {
				t.Fatalf("queue depth after restart = %d, want 1 (idempotent re-staging, no duplicate)", n)
			}

			// Release: the drainer delivers downstream; the node-scoped ack
			// must not delete the already-relocated downstream row.
			q.SetHold(false)
			deadline := time.Now().Add(20 * time.Second)
			for time.Now().Before(deadline) {
				if _, ok := seen.Load(payload); ok {
					break
				}
				time.Sleep(50 * time.Millisecond)
			}
			if _, ok := seen.Load(payload); !ok {
				t.Fatalf("released message %q never reached the sink", payload)
			}
			waitForQueueDrain(t, target, 20*time.Second)
			if got := hits.Load(); got != 1 {
				t.Fatalf("recorder executions = %d, want 1 (no duplicate delivery)", got)
			}

			// One logical instance carried the whole path; the final state is
			// terminal with delivery fields cleared — the row was relocated,
			// not deleted while already downstream.
			entities, err := target.entityStore.EntityListByAttribute(context.Background(), journalInstanceType, "workflow_id", target.workflow)
			if err != nil {
				t.Fatalf("list travellers: %v", err)
			}
			if len(entities) != 1 {
				t.Fatalf("traveller instances = %d, want 1", len(entities))
			}
			final, err := entityAttributesMap(target, entities[0].ID())
			if err != nil {
				t.Fatalf("read final attrs: %v", err)
			}
			if final["state"] != "completed" {
				t.Fatalf("final traveller state = %q, want completed", final["state"])
			}
			if final[travellerQueueStatusAttr] != "" || final["queue_payload"] != "" {
				t.Fatalf("queue fields not cleared after release+drain: %v", final)
			}
			t.Logf("held-queue %s: staged durably at q, re-adopted after restart, released to rec, instances=1 state=completed", kind)
		})
	}
}
