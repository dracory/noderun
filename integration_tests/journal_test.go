//go:build integration

package integrationtests

import (
	"context"
	"database/sql"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dracory/nodebase"
	_ "github.com/dracory/nodebase/builtin"
	noderunner "github.com/dracory/noderun"
	"github.com/dracory/nodestore"
)

// journalCount runs a COUNT(*) against a journal table with the
// dialect's placeholders.
func journalCount(t *testing.T, db *sql.DB, dialect, query string, args ...any) int {
	t.Helper()
	var n int
	if err := db.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatalf("journal count %q: %v", query, err)
	}
	return n
}

func journalWaitDrain(t *testing.T, target *testDatabase) {
	t.Helper()
	if _, err := waitForInboxRowCount(target.sqlDB, target.dialect, target.workflow, 0, 20*time.Second); err != nil {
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

			wf := placeholder(target.dialect, 1)
			instances := journalCount(t, target.sqlDB, target.dialect,
				"SELECT COUNT(*) FROM message_instances WHERE workflow_id = "+wf, target.workflow)
			if instances < 2 {
				t.Fatalf("%s: expected root+child instances, got %d", kind, instances)
			}
			arrived := journalCount(t, target.sqlDB, target.dialect,
				"SELECT COUNT(*) FROM message_travel_events WHERE workflow_id = "+wf+" AND event_type = 'arrived'", target.workflow)
			if arrived < 2 {
				t.Fatalf("%s: expected arrived events for both hops, got %d", kind, arrived)
			}
			completed := journalCount(t, target.sqlDB, target.dialect,
				"SELECT COUNT(*) FROM message_travel_events WHERE workflow_id = "+wf+" AND event_type = 'completed'", target.workflow)
			if completed < 1 {
				t.Fatalf("%s: expected completed events, got %d", kind, completed)
			}
			claimed := journalCount(t, target.sqlDB, target.dialect,
				"SELECT COUNT(*) FROM message_travel_events WHERE workflow_id = "+wf+" AND event_type = 'claimed'", target.workflow)
			if claimed < 1 {
				t.Fatalf("%s: lifecycle tier must record claim receipts, got %d", kind, claimed)
			}
			edges := journalCount(t, target.sqlDB, target.dialect,
				"SELECT COUNT(*) FROM message_lineage_edges WHERE workflow_id = "+wf+" AND edge_type = 'transform'", target.workflow)
			if edges != 1 {
				t.Fatalf("%s: one-in-one-out hop must record one transform edge, got %d", kind, edges)
			}
			// Payload hash + size recorded on every instance row.
			if got := journalCount(t, target.sqlDB, target.dialect,
				"SELECT COUNT(*) FROM message_instances WHERE workflow_id = "+wf+" AND (payload_hash IS NULL OR payload_hash = '')", target.workflow); got != 0 {
				t.Fatalf("%s: %d instance rows missing payload hash", kind, got)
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
			wf := placeholder(target.dialect, 1)
			for _, table := range []string{"message_instances", "message_travel_events", "message_lineage_edges"} {
				if got := journalCount(t, target.sqlDB, target.dialect,
					"SELECT COUNT(*) FROM "+table+" WHERE workflow_id = "+wf, target.workflow); got != 0 {
					t.Fatalf("%s: journal disabled but %s holds %d rows", kind, table, got)
				}
			}
		})
	}
}

// journalFailType emits one valid child then an unmarshalable sibling
// inside the same slice, forcing a write-set rollback on every attempt.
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
		nodestore.NewMessage().SetPayload(map[string]any{"bad": func() {}}),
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
			engine.ExecuteDownstream(context.Background(), target.workflow, "src", workflow,
				nodestore.NewMessage().SetPayload("payload"), nil)

			// Let several rolled-back attempts accumulate, then prove
			// no partial journal rows survived at the sink hop.
			waitForCondition(t, 15*time.Second, "several rolled-back attempts", func() bool {
				return controller.attempts.Load() >= 2
			})
			time.Sleep(300 * time.Millisecond)

			if got := journalCount(t, target.sqlDB, target.dialect,
				"SELECT COUNT(*) FROM message_instances WHERE workflow_id = "+placeholder(target.dialect, 1)+" AND location_node_id = 'sink'", target.workflow); got != 0 {
				t.Fatalf("%s: rolled-back slices left %d orphan instance rows at sink", kind, got)
			}
			if got := journalCount(t, target.sqlDB, target.dialect,
				"SELECT COUNT(*) FROM message_travel_events WHERE workflow_id = "+placeholder(target.dialect, 1)+" AND to_node_id = 'sink'", target.workflow); got != 0 {
				t.Fatalf("%s: rolled-back slices left %d orphan events at sink", kind, got)
			}
			if got := journalCount(t, target.sqlDB, target.dialect,
				"SELECT COUNT(*) FROM message_lineage_edges WHERE workflow_id = "+placeholder(target.dialect, 1)+" AND child_instance_id IN (SELECT id FROM message_instances WHERE location_node_id = 'sink')", target.workflow); got != 0 {
				t.Fatalf("%s: rolled-back slices left %d orphan edges", kind, got)
			}
			released := journalCount(t, target.sqlDB, target.dialect,
				"SELECT COUNT(*) FROM message_travel_events WHERE workflow_id = "+placeholder(target.dialect, 1)+" AND event_type = 'released'", target.workflow)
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
			wf := placeholder(target.dialect, 1)
			if got := journalCount(t, target.sqlDB, target.dialect,
				"SELECT COUNT(*) FROM message_travel_events WHERE workflow_id = "+wf, target.workflow); got == 0 {
				t.Fatalf("%s: expected journal history before cascade", kind)
			}
			if err := target.store.DeleteWorkflowInbox(target.workflow); err != nil {
				t.Fatalf("%s: cascade delete: %v", kind, err)
			}
			for _, table := range []string{"message_instances", "message_travel_events", "message_lineage_edges"} {
				if got := journalCount(t, target.sqlDB, target.dialect,
					"SELECT COUNT(*) FROM "+table+" WHERE workflow_id = "+wf, target.workflow); got != 0 {
					t.Fatalf("%s: cascade left %d rows in %s", kind, got, table)
				}
			}
		})
	}
}
