//go:build integration

package integrationtests

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dracory/nodebase"
	_ "github.com/dracory/nodebase/builtin"
	noderunner "github.com/dracory/noderunner"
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
// the journal rows mirror the processing that actually happened: one logical
// traveller instance arrives at both hops, lifecycle events record each hop,
// and the one-in-one-out hop leaves a transform lineage edge.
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
			if instances != 1 {
				t.Fatalf("%s: one-in-one-out hops must keep one traveller instance, got %d", kind, instances)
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

const journalIntegrationJoinType = "join"

type journalJoinController struct {
	seen atomic.Int64
}

type journalJoinNode struct {
	*nodebase.BaseNode
	controller *journalJoinController
}

func (n *journalJoinNode) Execute(_ context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	if n.controller.seen.Add(1) < 2 {
		return nil, nil
	}
	return nodestore.NewMessage().SetPayload("joined"), nil
}

// TestJournalFanOutJoinDAG proves the approved identity semantics on the real
// engine path: envelope clones stay unique, fan-out children are separate
// logical instances, one-to-one hops preserve each child instance, and a
// many-to-one join emits a fresh child with join-input edges from every
// consumed parent.
func TestJournalFanOutJoinDAG(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			controller := &journalJoinController{}
			engine := noderunner.NewWorkflowEngine()
			engine.RunnerID = "journal-dag-" + kind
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
				t.Fatalf("deploy fan/join flow on %s: %v", kind, err)
			}
			defer func() { _ = engine.StopWorkflow(target.workflow) }()
			engine.ExecuteDownstream(context.Background(), target.workflow, "src", workflow,
				nodestore.NewMessage().SetPayload("root"), nil)
			journalWaitDrain(t, target)

			instances := journalCount(t, target, journalInstanceType, nil)
			if instances != 4 {
				entities, _ := target.entityStore.EntityListByAttribute(context.Background(), journalInstanceType, "workflow_id", target.workflow)
				for _, entity := range entities {
					attrs, _ := entityAttributesMap(target, entity.ID())
					t.Logf("%s instance %s: %v", kind, entity.ID(), attrs)
				}
				edgeEntities, _ := target.entityStore.EntityListByAttribute(context.Background(), journalEdgeType, "workflow_id", target.workflow)
				for _, entity := range edgeEntities {
					attrs, _ := entityAttributesMap(target, entity.ID())
					t.Logf("%s edge %s: %v", kind, entity.ID(), attrs)
				}
				eventEntities, _ := target.entityStore.EntityListByAttribute(context.Background(), journalEventType, "workflow_id", target.workflow)
				for _, entity := range eventEntities {
					attrs, _ := entityAttributesMap(target, entity.ID())
					t.Logf("%s event %s: %v", kind, entity.ID(), attrs)
				}
				t.Fatalf("%s: want root + two fan-out children + joined child = 4 instances, got %d", kind, instances)
			}
			for edgeType, want := range map[string]int{"copy": 2, "transform": 2, "join-input": 2} {
				if got := journalCount(t, target, journalEdgeType, map[string]string{"edge_type": edgeType}); got != want {
					t.Fatalf("%s: %s edges = %d, want %d", kind, edgeType, got, want)
				}
			}
			if controller.seen.Load() != 2 {
				t.Fatalf("%s: join saw %d inputs, want 2", kind, controller.seen.Load())
			}
			// The joined child inherits the root through its primary current
			// input while the DAG records the other consumed input too.
			joinedParents := 0
			edges, err := target.entityStore.EntityListByAttribute(context.Background(), journalEdgeType, "edge_type", "join-input")
			if err != nil {
				t.Fatalf("list join edges on %s: %v", kind, err)
			}
			var joinedID string
			for _, edge := range edges {
				attrs, err := entityAttributesMap(target, edge.ID())
				if err != nil {
					t.Fatalf("join edge attrs on %s: %v", kind, err)
				}
				joinedID = attrs["child_instance_id"]
				joinedParents++
			}
			if joinedParents != 2 || joinedID == "" {
				t.Fatalf("%s: join DAG parents=%d child=%q", kind, joinedParents, joinedID)
			}
			joinedAttrs, err := entityAttributesMap(target, joinedID)
			if err != nil {
				t.Fatalf("joined instance attrs on %s: %v", kind, err)
			}
			if joinedAttrs["root_id"] == "" || joinedAttrs["root_id"] == joinedID {
				t.Fatalf("%s: joined child root attribution invalid: %v", kind, joinedAttrs)
			}
			t.Logf("journal DAG %s: instances=%d copy=2 transform=2 joinInput=2", kind, instances)
		})
	}
}

// TestJournalParkedJoinLineageSurvivesRunnerRestart proves the parked join
// set is recoverable from persisted journal state rather than engine memory.
func TestJournalParkedJoinLineageSurvivesRunnerRestart(t *testing.T) {
	for _, kind := range databaseKinds {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			target := openTestDatabase(t, kind)
			controller := &journalJoinController{}
			workflow := nodestore.NewWorkflow(target.workflow).
				SetID(target.workflow).
				SetNodes([]nodestore.NodeInterface{
					nodestore.NewNode("a", "junction").SetData(map[string]interface{}{}),
					nodestore.NewNode("b", "junction").SetData(map[string]interface{}{}),
					nodestore.NewNode("join", journalIntegrationJoinType).SetData(map[string]interface{}{}),
					nodestore.NewNode("sink", "debug").SetData(map[string]interface{}{}),
				}).
				SetEdges([]nodestore.EdgeInterface{
					nodestore.NewEdge("a-join", "a", "join"),
					nodestore.NewEdge("b-join", "b", "join"),
					nodestore.NewEdge("join-sink", "join", "sink"),
				})
			boot := func(runner string) *noderunner.WorkflowEngine {
				engine := noderunner.NewWorkflowEngine()
				engine.RunnerID = runner
				engine.DurableInboxStore = target.store
				engine.TravelJournal = noderunner.JournalOptions{Enabled: true, EventTier: noderunner.JournalEventLifecycle}
				if err := engine.RegisterNodeType(journalIntegrationJoinType, func(node nodestore.NodeInterface, _ nodebase.NodeHost) (nodebase.NodeExecutor, error) {
					return &journalJoinNode{BaseNode: nodebase.NewBaseNode(node), controller: controller}, nil
				}); err != nil {
					t.Fatalf("register join %s on %s: %v", runner, kind, err)
				}
				if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
					t.Fatalf("deploy restart flow %s on %s: %v", runner, kind, err)
				}
				return engine
			}

			first := boot("journal-restart-a-" + kind)
			first.ExecuteDownstream(context.Background(), target.workflow, "a", workflow,
				nodestore.NewMessage().SetPayload("first"), nil)
			journalWaitDrain(t, target)
			if got := journalCount(t, target, journalInstanceType, map[string]string{"state": "parked"}); got != 1 {
				t.Fatalf("%s: first input parked %d instances, want 1", kind, got)
			}
			// A new engine has no travelParked memory, so its journal runtime
			// must recover the parked input from persisted journal state.
			defer func() { _ = first.StopWorkflow(target.workflow) }()

			second := boot("journal-restart-b-" + kind)
			defer func() { _ = second.StopWorkflow(target.workflow) }()
			second.ExecuteDownstream(context.Background(), target.workflow, "b", workflow,
				nodestore.NewMessage().SetPayload("second"), nil)
			journalWaitDrain(t, target)

			if got := journalCount(t, target, journalEdgeType, map[string]string{"edge_type": "join-input"}); got != 2 {
				t.Fatalf("%s: restarted runner wrote %d join-input edges, want 2", kind, got)
			}
			if got := journalCount(t, target, journalInstanceType, map[string]string{"state": "parked"}); got != 0 {
				t.Fatalf("%s: consumed parked inputs remaining = %d", kind, got)
			}
		})
	}
}
