//go:build integration

package integrationtests

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dracory/nodebase"
	_ "github.com/dracory/nodebase/builtin"
	noderunner "github.com/dracory/noderun"
	"github.com/dracory/nodestore"
)

const (
	journalInstanceType = "noderun_journal_instance"
	journalEventType    = "noderun_journal_event"
	journalEdgeType     = "noderun_journal_edge"
)

// journalCount counts journal entities of one type for the target workflow,
// optionally requiring exact attribute values. Assertions go through the
// entitystore API instead of coupling the tests to the EAV table layout.
func journalCount(t *testing.T, target *testDatabase, entityType string, required map[string]string) int {
	t.Helper()
	entities, err := target.entityStore.EntityListByAttribute(context.Background(), entityType, "workflow_id", target.workflow)
	if err != nil {
		t.Fatalf("list journal %s entities: %v", entityType, err)
	}
	count := 0
	for _, entity := range entities {
		attrs, err := entityAttributesMap(target, entity.ID())
		if err != nil {
			t.Fatalf("read journal %s attributes %s: %v", entityType, entity.ID(), err)
		}
		matches := true
		for key, want := range required {
			if attrs[key] != want {
				matches = false
				break
			}
		}
		if matches {
			count++
		}
	}
	return count
}

// journalOrphanEdgeCount counts lineage edges whose child instance no longer
// exists. A rolled-back write-set must not leave this shape behind.
func journalOrphanEdgeCount(t *testing.T, target *testDatabase) int {
	t.Helper()
	entities, err := target.entityStore.EntityListByAttribute(context.Background(), journalEdgeType, "workflow_id", target.workflow)
	if err != nil {
		t.Fatalf("list journal edges: %v", err)
	}
	orphans := 0
	for _, edge := range entities {
		attrs, err := entityAttributesMap(target, edge.ID())
		if err != nil {
			t.Fatalf("read journal edge attributes %s: %v", edge.ID(), err)
		}
		childID := attrs["child_instance_id"]
		if childID == "" {
			orphans++
			continue
		}
		child, err := target.entityStore.EntityFindByID(context.Background(), childID)
		if err != nil {
			t.Fatalf("find journal child instance %s: %v", childID, err)
		}
		if child == nil {
			orphans++
		}
	}
	return orphans
}

func journalMissingPayloadHashCount(t *testing.T, target *testDatabase) int {
	t.Helper()
	entities, err := target.entityStore.EntityListByAttribute(context.Background(), journalInstanceType, "workflow_id", target.workflow)
	if err != nil {
		t.Fatalf("list journal instances: %v", err)
	}
	missing := 0
	for _, entity := range entities {
		attrs, err := entityAttributesMap(target, entity.ID())
		if err != nil {
			t.Fatalf("read journal instance attributes %s: %v", entity.ID(), err)
		}
		if attrs["payload_hash"] == "" {
			missing++
		}
	}
	return missing
}

func journalWaitDrain(t *testing.T, target *testDatabase) {
	t.Helper()
	if _, err := waitForInboxRowCount(target, 0, 20*time.Second); err != nil {
		t.Fatalf("journal drain on %s: %v", target.name, err)
	}
	// Journal rows commit in the same slice transaction, so a drained
	// inbox implies the journal committed too; a small settle window
	// covers the last committed slice.
	time.Sleep(150 * time.Millisecond)
}

func journalFlowDefinition(workflowID string) nodestore.WorkflowInterface {
	return nodestore.NewWorkflow(workflowID).
		SetID(workflowID).
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("mid", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("dbg", "debug").SetData(map[string]interface{}{}),
		}).
		SetEdges([]nodestore.EdgeInterface{
			nodestore.NewEdge("e1", "src", "mid"),
			nodestore.NewEdge("e2", "mid", "dbg"),
		})
}

func bootJournalEngine(t *testing.T, target *testDatabase, runnerID string, opts noderunner.JournalOptions) *noderunner.WorkflowEngine {
	t.Helper()
	engine := noderunner.NewWorkflowEngine()
	engine.RunnerID = runnerID
	engine.DurableInboxStore = target.store
	engine.TravelJournal = opts
	workflow := journalFlowDefinition(target.workflow)
	if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("deploy journal workflow on %s: %v", target.name, err)
	}
	engine.ExecuteDownstream(context.Background(), target.workflow, "src", workflow,
		nodestore.NewMessage().SetPayload("journal-payload"), nil)
	return engine
}

// TestJournalReflectsProcessing proves on every supported database that
// the journal rows mirror the processing that actually happened: a root
// instance arrived at mid, a child instance arrived at dbg, the hop
// produced arrived/completed events, and the one-in-one-out hop left a
// transform lineage edge.
func TestJournalReflectsProcessing(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			engine := bootJournalEngine(t, target, "journal-runner-"+kind, noderunner.JournalOptions{
				Enabled:   true,
				EventTier: noderunner.JournalEventLifecycle,
			})
			defer func() { _ = engine.StopWorkflow(target.workflow) }()
			journalWaitDrain(t, target)

			instances := journalCount(t, target, journalInstanceType, nil)
			if instances < 2 {
				t.Fatalf("%s: expected root+child instances, got %d", kind, instances)
			}
			arrived := journalCount(t, target, journalEventType, map[string]string{"event_type": "arrived"})
			if arrived < 2 {
				t.Fatalf("%s: expected arrived events for both hops, got %d", kind, arrived)
			}
			completed := journalCount(t, target, journalEventType, map[string]string{"event_type": "completed"})
			if completed < 1 {
				t.Fatalf("%s: expected completed events, got %d", kind, completed)
			}
			claimed := journalCount(t, target, journalEventType, map[string]string{"event_type": "claimed"})
			if claimed < 1 {
				t.Fatalf("%s: lifecycle tier must record claim receipts, got %d", kind, claimed)
			}
			edges := journalCount(t, target, journalEdgeType, map[string]string{"edge_type": "transform"})
			if edges != 1 {
				t.Fatalf("%s: one-in-one-out hop must record one transform edge, got %d", kind, edges)
			}
			// Payload hash + size recorded on every instance entity.
			if got := journalMissingPayloadHashCount(t, target); got != 0 {
				t.Fatalf("%s: %d instance entities missing payload hash", kind, got)
			}
			t.Logf("journal %s: instances=%d arrived=%d completed=%d claimed=%d transformEdges=%d",
				kind, instances, arrived, completed, claimed, edges)
		})
	}
}

// TestJournalDisabledWritesNothing proves the enable flag gates all
// journal writes on every database.
func TestJournalDisabledWritesNothing(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			engine := bootJournalEngine(t, target, "journal-off-"+kind, noderunner.JournalOptions{Enabled: false})
			defer func() { _ = engine.StopWorkflow(target.workflow) }()
			journalWaitDrain(t, target)
			for _, entityType := range []string{journalInstanceType, journalEventType, journalEdgeType} {
				if got := journalCount(t, target, entityType, nil); got != 0 {
					t.Fatalf("%s: journal disabled but %s holds %d entities", kind, entityType, got)
				}
			}
		})
	}
}

// journalFailType emits two valid children inside the same slice. The store
// wrapper fails the second inbox entity create during the transaction flush,
// forcing a real write-set rollback on every attempt.
const journalFailType = "integration-journal-fail-producer"

type journalFailController struct {
	attempts atomic.Int64
}

type journalFailNode struct {
	*nodebase.BaseNode
	controller *journalFailController
}

func (n *journalFailNode) Execute(_ context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	n.controller.attempts.Add(1)
	return nodestore.NewMessage().SetPayload("out"), nil
}

func (n *journalFailNode) Expand(output nodestore.MessageInterface) []nodestore.MessageInterface {
	return []nodestore.MessageInterface{
		nodestore.NewMessage().SetPayload("valid-child"),
		nodestore.NewMessage().SetPayload("flush-failure-trigger"),
	}
}

// TestJournalMidSliceFailureNoOrphans proves write-set atomicity covers
// the journal: every rolled-back slice leaves zero journal rows for the
// downstream hop on all three databases, while the claim-release
// compensation is journaled autocommit (released events DO appear).
func TestJournalMidSliceFailureNoOrphans(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			target.store = nodestore.NewEntityInboxStore(newFailNthInboxCreateStore(target.entityStore, 2, -1), target.sqlDB, target.dialect)
			controller := &journalFailController{}
			engine := noderunner.NewWorkflowEngine()
			engine.RunnerID = "journal-fail-runner-" + kind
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
			// This slice deliberately fails forever, so the traversal never
			// drains. Execute it asynchronously; a synchronous call would
			// legitimately retry inside ExecuteDownstream and never reach the
			// assertions.
			go engine.ExecuteDownstream(context.Background(), target.workflow, "src", workflow,
				nodestore.NewMessage().SetPayload("payload"), nil)

			// Let several rolled-back attempts accumulate, then prove
			// no partial journal rows survived at the sink hop.
			waitForCondition(t, 15*time.Second, "several rolled-back attempts", func() bool {
				return controller.attempts.Load() >= 2
			})
			time.Sleep(300 * time.Millisecond)

			if got := journalCount(t, target, journalInstanceType, map[string]string{"location_node_id": "sink"}); got != 0 {
				t.Fatalf("%s: rolled-back slices left %d orphan instance entities at sink", kind, got)
			}
			if got := journalCount(t, target, journalEventType, map[string]string{"to_node_id": "sink"}); got != 0 {
				t.Fatalf("%s: rolled-back slices left %d orphan events at sink", kind, got)
			}
			if got := journalOrphanEdgeCount(t, target); got != 0 {
				t.Fatalf("%s: rolled-back slices left %d orphan lineage edges", kind, got)
			}
			released := journalCount(t, target, journalEventType, map[string]string{"event_type": "released"})
			if released < 1 {
				t.Fatalf("%s: rolled-back claims must leave released journal receipts, got %d", kind, released)
			}
			t.Logf("journal rollback %s: attempts=%d orphans=0 released=%d", kind, controller.attempts.Load(), released)
		})
	}
}

// TestJournalCascadeOnWorkflowDelete proves retention's cascade half:
// DeleteWorkflowInbox removes the workflow's journal history too.
func TestJournalCascadeOnWorkflowDelete(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			engine := bootJournalEngine(t, target, "journal-cascade-"+kind, noderunner.JournalOptions{Enabled: true})
			journalWaitDrain(t, target)
			_ = engine.StopWorkflow(target.workflow)
			if got := journalCount(t, target, journalEventType, nil); got == 0 {
				t.Fatalf("%s: expected journal history before cascade", kind)
			}
			if err := target.store.DeleteWorkflowInbox(target.workflow); err != nil {
				t.Fatalf("%s: cascade delete: %v", kind, err)
			}
			for _, entityType := range []string{journalInstanceType, journalEventType, journalEdgeType} {
				if got := journalCount(t, target, entityType, nil); got != 0 {
					t.Fatalf("%s: cascade left %d entities in %s", kind, got, entityType)
				}
			}
		})
	}
}
