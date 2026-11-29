//go:build integration

package integrationtests

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/dracory/nodebase"
	_ "github.com/dracory/nodebase/builtin"
	noderunner "github.com/dracory/noderun"
	"github.com/dracory/nodestore"
)

var databaseKinds = []string{"mysql", "postgres", "sqlite"}

func TestConcurrentClaimMultiRunner(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			const total = 300
			nodes := []string{"node-a", "node-b", "node-c"}
			expectedIDs := seedInboxMessages(t, target, total, nodes, kind+"-concurrent")
			log := newProcessingLog()

			runnerErrors := runWorkerGroup(4, "claim-runner", target, log, total, 30*time.Second, 2*time.Millisecond, 0, 60*time.Second)
			for _, err := range runnerErrors {
				if err != nil {
					t.Fatalf("concurrent runner failed: %v", err)
				}
			}

			summary := log.summary()
			violations := log.overlapViolations()
			missing := log.missingCompleted(expectedIDs)
			remaining, countErr := countInboxRows(target.sqlDB, target.dialect, target.workflow, "")
			if countErr != nil {
				t.Fatalf("count remaining rows: %v", countErr)
			}

			t.Logf("concurrent-claim %s: messages=%d runners=4 node-inboxes=%d started=%d completedDeliveries=%d ackedDeliveries=%d uniqueCompleted=%d uniqueAcked=%d duplicates=%d overlapViolations=%d remainingRows=%d",
				kind, total, len(nodes), summary.startedDeliveries, summary.completedDeliveries, summary.ackedDeliveries,
				summary.uniqueCompleted, summary.uniqueAcked, summary.duplicates, len(violations), remaining)

			if len(violations) != 0 {
				t.Fatalf("overlapping processing windows detected (%d): %s", len(violations), firstViolations(violations, 3))
			}
			if len(missing) != 0 {
				t.Fatalf("messages missing after concurrent drain: %d of %d (first missing: %v)", len(missing), total, firstStrings(missing, 5))
			}
			if summary.duplicates != 0 {
				t.Fatalf("unexpected duplicate deliveries without runner crash or short claim expiry: %d", summary.duplicates)
			}
			if summary.uniqueAcked != total {
				t.Fatalf("acked message count = %d, want %d", summary.uniqueAcked, total)
			}
			if remaining != 0 {
				t.Fatalf("inbox rows remaining after successful drain: %d", remaining)
			}
		})
	}
}

func TestFreezeAndResumeMultiRunner(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			runCount := 1
			if kind == "postgres" {
				// PostgreSQL runs twice in one invocation so timing-sensitive
				// recovery regressions cannot hide behind a single lucky pass.
				runCount = 2
			}
			for run := 1; run <= runCount; run++ {
				run := run
				t.Run(fmt.Sprintf("run-%d", run), func(t *testing.T) {
					runFreezeAndResumeLeg(t, kind, run)
				})
			}
		})
	}
}

const (
	freezeRecorderType = "integration-freeze-recorder"
	freezeClaimTTL     = 3 * time.Second
	freezeWarmupRuns   = 3
	freezeProcessDelay = 2 * time.Millisecond
)

// freezeController coordinates the in-process crash simulation. Each
// crash-generation runner processes a few rows normally, then completes
// the application-side effect of one more row but blocks before returning
// to the engine. The engine therefore never reaches its post-dispatch
// acknowledgement for that row, which is exactly the crash gap being
// tested. The blocked goroutines are released only after the resumed
// runners have drained the durable rows.
type freezeController struct {
	log        *processingLog
	runnerIDs  []string
	blockAfter int

	mu         sync.Mutex
	starts     map[string]int
	blocked    map[string]bool
	allBlocked chan struct{}
	release    chan struct{}
	closeOnce  sync.Once
}

func newFreezeController(log *processingLog, runnerIDs []string, blockAfter int) *freezeController {
	return &freezeController{
		log:        log,
		runnerIDs:  append([]string(nil), runnerIDs...),
		blockAfter: blockAfter,
		starts:     map[string]int{},
		blocked:    map[string]bool{},
		allBlocked: make(chan struct{}),
		release:    make(chan struct{}),
	}
}

func (c *freezeController) noteExecution(runnerID string) {
	c.mu.Lock()
	c.starts[runnerID]++
	shouldBlock := c.starts[runnerID] > c.blockAfter
	if shouldBlock && !c.blocked[runnerID] {
		c.blocked[runnerID] = true
		if len(c.blocked) == len(c.runnerIDs) {
			close(c.allBlocked)
		}
	}
	c.mu.Unlock()
	if shouldBlock {
		<-c.release
	}
}

func (c *freezeController) waitAllBlocked(timeout time.Duration) error {
	select {
	case <-c.allBlocked:
		return nil
	case <-time.After(timeout):
		c.mu.Lock()
		blocked := len(c.blocked)
		c.mu.Unlock()
		return fmt.Errorf("only %d of %d crash runners reached an in-flight claim within %s", blocked, len(c.runnerIDs), timeout)
	}
}

func (c *freezeController) releaseAll() {
	c.closeOnce.Do(func() { close(c.release) })
}

// freezeRecorderNode is the test-only sink executed by the real engine.
// Returning nil ends the branch, so the pre-seeded 500 rows are the only
// rows in the durable inbox table; no downstream amplification rows are
// introduced by the sink itself.
type freezeRecorderNode struct {
	*nodebase.BaseNode
	runnerID   string
	controller *freezeController
	block      bool
}

func (n *freezeRecorderNode) Execute(_ context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	if input == nil {
		return nil, nil
	}
	token, _ := n.controller.log.start(input.GetID(), 0, n.runnerID)
	time.Sleep(freezeProcessDelay)
	n.controller.log.finish(token, true)
	if n.block {
		n.controller.noteExecution(n.runnerID)
	}
	return nil, nil
}

func freezeWorkflowDefinition(workflowID string) nodestore.WorkflowInterface {
	return nodestore.NewWorkflow(workflowID).
		SetID(workflowID).
		SetNodes([]nodestore.NodeInterface{
			// The inject node is a long-lived stopper with no outgoing
			// edges: it keeps the deployed workflow running without
			// injecting any messages into the measured population.
			nodestore.NewNode("seed", "inject").SetData(map[string]interface{}{"repeatType": "none"}),
			nodestore.NewNode("node-a", freezeRecorderType).SetData(map[string]interface{}{}),
			nodestore.NewNode("node-b", freezeRecorderType).SetData(map[string]interface{}{}),
			nodestore.NewNode("node-c", freezeRecorderType).SetData(map[string]interface{}{}),
		}).
		SetEdges([]nodestore.EdgeInterface{
			nodestore.NewEdge("e-a-b", "node-a", "node-b"),
			nodestore.NewEdge("e-b-c", "node-b", "node-c"),
		})
}

func bootFreezeEngine(t *testing.T, target *testDatabase, runnerID string, controller *freezeController, block bool) (*noderunner.WorkflowEngine, nodestore.WorkflowInterface) {
	t.Helper()
	engine := noderunner.NewWorkflowEngine()
	engine.RunnerID = runnerID
	engine.LeaseTTL = freezeClaimTTL
	engine.DurableInboxStore = target.store

	blockGeneration := block
	if err := engine.RegisterNodeType(freezeRecorderType, func(node nodestore.NodeInterface, _ nodebase.NodeHost) (nodebase.NodeExecutor, error) {
		return &freezeRecorderNode{
			BaseNode:   nodebase.NewBaseNode(node),
			runnerID:   runnerID,
			controller: controller,
			block:      blockGeneration,
		}, nil
	}); err != nil {
		t.Fatalf("register freeze recorder on %s: %v", runnerID, err)
	}

	workflow := freezeWorkflowDefinition(target.workflow)
	if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("deploy freeze workflow on %s: %v", runnerID, err)
	}
	return engine, workflow
}

func runnerNodeKey(runnerID, nodeID string) string {
	return runnerID + "\x00" + nodeID
}

// arrangeClaimMatrix fills the runner/node claim matrix required by the
// review. The first row in every runner is a genuine engine-generated
// in-flight claim. The remaining rows are claimed through the production
// store API because the unmodified engine starts only one serial recovery
// traversal per runner per deploy; it cannot naturally hold concurrent
// claims in three separate node inboxes for that same runner.
func arrangeClaimMatrix(t *testing.T, target *testDatabase, runnerIDs, nodeIDs []string) (realClaims int, arrangedClaims int) {
	t.Helper()
	realRows, err := loadInboxRowStates(target.sqlDB, target.dialect, target.workflow, "claimed")
	if err != nil {
		t.Fatalf("load engine-generated claimed rows: %v", err)
	}
	if len(realRows) != len(runnerIDs) {
		t.Fatalf("engine-generated in-flight claims = %d, want one per runner (%d)", len(realRows), len(runnerIDs))
	}
	realClaims = len(realRows)

	covered := map[string]bool{}
	for _, row := range realRows {
		covered[runnerNodeKey(row.ClaimedBy, row.NodeID)] = true
	}
	pendingRows, err := loadInboxRowStates(target.sqlDB, target.dialect, target.workflow, "pending")
	if err != nil {
		t.Fatalf("load pending rows for claim matrix: %v", err)
	}
	used := map[int64]bool{}
	for _, runnerID := range runnerIDs {
		for _, nodeID := range nodeIDs {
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
				t.Fatalf("no pending row available for runner %s node %s while arranging claim matrix", runnerID, nodeID)
			}
			claimed, err := target.store.ClaimInboxItem(target.workflow, selected.ID, runnerID, freezeClaimTTL)
			if err != nil {
				t.Fatalf("arrange claim seq %d for runner %s node %s: %v", selected.Sequence, runnerID, nodeID, err)
			}
			if !claimed {
				t.Fatalf("arrange claim seq %d for runner %s node %s was not accepted", selected.Sequence, runnerID, nodeID)
			}
			used[selected.Sequence] = true
			arrangedClaims++
		}
	}
	return realClaims, arrangedClaims
}

func assertClaimMatrix(t *testing.T, rows []inboxRowState, runnerIDs, nodeIDs []string) {
	t.Helper()
	coverage := map[string]int{}
	for _, row := range rows {
		coverage[runnerNodeKey(row.ClaimedBy, row.NodeID)]++
	}
	for _, runnerID := range runnerIDs {
		for _, nodeID := range nodeIDs {
			if coverage[runnerNodeKey(runnerID, nodeID)] == 0 {
				t.Fatalf("claim matrix missing runner %s node %s; rows=%v", runnerID, nodeID, rows)
			}
		}
	}
}

func runFreezeAndResumeLeg(t *testing.T, kind string, run int) {
	t.Helper()
	target := openTestDatabase(t, kind)
	const total = 500
	nodes := []string{"node-a", "node-b", "node-c"}
	expectedIDs := seedInboxMessages(t, target, total, nodes, fmt.Sprintf("%s-freeze-run-%d", kind, run))
	log := newProcessingLog()

	beforeCrash, err := countInboxRows(target.sqlDB, target.dialect, target.workflow, "")
	if err != nil {
		t.Fatalf("count rows before crash: %v", err)
	}
	if beforeCrash != total {
		t.Fatalf("rows before crash = %d, want %d", beforeCrash, total)
	}

	crashRunners := []string{"crash-runner-0", "crash-runner-1", "crash-runner-2", "crash-runner-3"}
	crashController := newFreezeController(log, crashRunners, freezeWarmupRuns)
	defer crashController.releaseAll()

	crashEngines := make([]*noderunner.WorkflowEngine, 0, len(crashRunners))
	for _, runnerID := range crashRunners {
		engine, _ := bootFreezeEngine(t, target, runnerID, crashController, true)
		crashEngines = append(crashEngines, engine)
	}
	if err := crashController.waitAllBlocked(30 * time.Second); err != nil {
		t.Fatalf("crash runners did not reach the post-process/pre-ack gap: %v", err)
	}

	// Complete the required four-runners-by-three-inboxes matrix before
	// the crash instant. The first claim in each runner was generated by a
	// booted engine; the fill uses the production store claim API because
	// one unmodified engine recovery traversal is serial per runner.
	realClaims, arrangedClaims := arrangeClaimMatrix(t, target, crashRunners, nodes)

	for _, engine := range crashEngines {
		_ = engine.StopWorkflow(target.workflow)
	}
	crashTime := time.Now()

	afterCrash, err := countInboxRows(target.sqlDB, target.dialect, target.workflow, "")
	if err != nil {
		t.Fatalf("count rows after crash: %v", err)
	}
	claimedRows, err := loadInboxRowStates(target.sqlDB, target.dialect, target.workflow, "claimed")
	if err != nil {
		t.Fatalf("load claimed rows after crash: %v", err)
	}
	claimedAfterCrash := len(claimedRows)
	if claimedAfterCrash != len(crashRunners)*len(nodes) {
		t.Fatalf("claimed rows at crash = %d, want exactly one per runner/node (%d); rows=%v", claimedAfterCrash, len(crashRunners)*len(nodes), claimedRows)
	}
	assertClaimMatrix(t, claimedRows, crashRunners, nodes)
	crashMessageIDs := make([]string, 0, claimedAfterCrash)
	crashMessageSet := map[string]bool{}
	for _, row := range claimedRows {
		if row.MessageID == "" {
			t.Fatalf("claimed row seq %d has no decodable message ID", row.Sequence)
		}
		crashMessageIDs = append(crashMessageIDs, row.MessageID)
		crashMessageSet[row.MessageID] = true
	}

	// A fresh deployment only reloads another runner's claims after their
	// expiry. Wait out the same claim TTL used by both engine and arranged
	// claims before booting the replacement runners.
	time.Sleep(freezeClaimTTL + 300*time.Millisecond)

	resumeRunners := []string{"resume-runner-0", "resume-runner-1", "resume-runner-2", "resume-runner-3"}
	resumeController := newFreezeController(log, resumeRunners, int(^uint(0)>>1))
	resumeEngines := make([]*noderunner.WorkflowEngine, 0, len(resumeRunners))
	for _, runnerID := range resumeRunners {
		engine, _ := bootFreezeEngine(t, target, runnerID, resumeController, false)
		resumeEngines = append(resumeEngines, engine)
	}
	afterResume, err := waitForInboxRowCount(target.sqlDB, target.dialect, target.workflow, 0, 60*time.Second)
	if err != nil {
		t.Fatalf("resume drain failed: %v", err)
	}
	for _, engine := range resumeEngines {
		_ = engine.StopWorkflow(target.workflow)
	}

	summary := log.summary()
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

	t.Logf("freeze-resume %s run=%d: booted-engine crash plus documented matrix arrangement, messages=%d runners=4 node-inboxes=%d rowsBeforeCrash=%d rowsAfterCrash=%d claimedAfterCrash=%d engineClaims=%d arrangedClaims=%d recoveredClaims=%d rowsAfterResume=%d started=%d completedDeliveries=%d uniqueCompleted=%d loss=%d duplicateDeliveries=%d expectedCrashDuplicates=%d unexpectedDuplicates=%d overlapViolations=%d",
		kind, run, total, len(nodes), beforeCrash, afterCrash, claimedAfterCrash, realClaims, arrangedClaims,
		recoveredCount, afterResume, summary.startedDeliveries, summary.completedDeliveries,
		summary.uniqueCompleted, len(missing), summary.duplicates, expectedCrashDuplicates, len(unexpectedDuplicates), len(violations))

	if len(violations) != 0 {
		t.Fatalf("overlapping processing windows detected (%d): %s", len(violations), firstViolations(violations, 3))
	}
	if len(missing) != 0 {
		t.Fatalf("message loss after freeze/resume: %d of %d missing (first missing: %v)", len(missing), total, firstStrings(missing, 5))
	}
	if afterResume != 0 {
		t.Fatalf("inbox rows remaining after resume: %d", afterResume)
	}
	if recoveredCount != claimedAfterCrash {
		t.Fatalf("recovered crash claims = %d, want every claimed-at-crash row (%d)", recoveredCount, claimedAfterCrash)
	}
	if len(unexpectedDuplicates) != 0 {
		t.Fatalf("duplicate completions outside the claimed-at-crash set: %v", firstStrings(unexpectedDuplicates, 5))
	}
}

func firstViolations(violations []string, limit int) string {
	if len(violations) > limit {
		violations = violations[:limit]
	}
	return fmt.Sprintf("%v", violations)
}

func firstStrings(values []string, limit int) []string {
	if len(values) > limit {
		return values[:limit]
	}
	return values
}
