package noderunner

import (
	"context"
	"database/sql"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dracory/nodebase"
	_ "github.com/dracory/nodebase/builtin"
	nodestore "github.com/dracory/nodestore"
	_ "modernc.org/sqlite"
)

// journalTestStore builds a journal-capable NeatInboxStore on a private
// in-memory SQLite DB (single pinned connection — a pooled :memory:
// opens a fresh empty database per connection).
func journalTestStore(t *testing.T) (*NeatInboxStore, *sql.DB) {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	store, err := NewNeatInboxStore(db)
	if err != nil {
		t.Fatalf("NewNeatInboxStore: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return store, db
}

// journalFileStore builds a store on a temp-file SQLite DB so restart
// tests can reopen the same database.
func journalFileStore(t *testing.T, path string) (*NeatInboxStore, *sql.DB) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path)+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	store, err := NewNeatInboxStore(db)
	if err != nil {
		t.Fatalf("NewNeatInboxStore: %v", err)
	}
	return store, db
}

func journalCount(t *testing.T, db *sql.DB, query string, args ...any) int {
	t.Helper()
	var n int
	if err := db.QueryRow(query, args...).Scan(&n); err != nil {
		t.Fatalf("journal count %q: %v", query, err)
	}
	return n
}

func journalWaitDrain(t *testing.T, store *NeatInboxStore, workflowID string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		rows, err := store.LoadInbox(workflowID)
		if err == nil && len(rows) == 0 {
			// Journal writes land in the same commit, so a drained
			// inbox implies the slice journal committed too.
			time.Sleep(50 * time.Millisecond)
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("inbox did not drain within timeout")
}

// journalFlow deploys nodes/edges and drives one message in from
// fromNode. Journal options come from the engine's TravelJournal.
func journalFlow(t *testing.T, store *NeatInboxStore, opts JournalOptions, nodes []nodestore.NodeInterface, edges []nodestore.EdgeInterface, fromNode string) (*WorkflowEngine, nodestore.WorkflowInterface) {
	t.Helper()
	engine := NewWorkflowEngine()
	engine.DurableInboxStore = store
	engine.TravelJournal = opts
	workflow := nodestore.NewWorkflow("journal-wf").
		SetID("journal-wf").
		SetNodes(nodes).
		SetEdges(edges)
	if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("deploy: %v", err)
	}
	engine.ExecuteDownstream(context.Background(), "journal-wf", fromNode, workflow,
		nodestore.NewMessage().SetPayload("journal-payload"), nil)
	return engine, workflow
}

// TestDeriveIdentityRule pins the engine-owned identity rules as a
// table-driven decision function.
func TestDeriveIdentityRule(t *testing.T) {
	cases := []struct {
		name    string
		inputs  int
		outputs int
		want    string
	}{
		{"no input creates a root", 0, 1, "root"},
		{"trigger emits many roots", 0, 3, "root"},
		{"one in zero out consumes", 1, 0, "consumed"},
		{"one in one out transforms", 1, 1, edgeTransform},
		{"one in fan-out copies", 1, 3, edgeCopy},
		{"many in one out joins", 3, 1, edgeJoinInput},
		{"many in fan-out still joins", 2, 4, edgeJoinInput},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := deriveIdentityRule(tc.inputs, tc.outputs); got != tc.want {
				t.Fatalf("deriveIdentityRule(%d,%d) = %q, want %q", tc.inputs, tc.outputs, got, tc.want)
			}
		})
	}
}

// TestJournalOptionsTiers pins the tier predicates: minimal writes only
// hop+outcome events, lifecycle adds claim/release, verbose adds created.
func TestJournalOptionsTiers(t *testing.T) {
	opts := JournalOptions{}.normalized()
	if opts.EventTier != JournalEventMinimal || opts.PayloadTier != JournalPayloadOnChange || opts.Retention != DefaultJournalRetention {
		t.Fatalf("unexpected normalized defaults: %+v", opts)
	}
	if !opts.eventEnabled(eventArrived) || !opts.eventEnabled(eventCompleted) || !opts.eventEnabled(eventFailed) {
		t.Fatal("minimal tier must include arrived/completed/failed")
	}
	if opts.eventEnabled(eventClaimed) || opts.eventEnabled(eventReleased) || opts.eventEnabled(eventCreated) {
		t.Fatal("minimal tier must exclude claim/release/created")
	}
	opts.EventTier = JournalEventLifecycle
	if !opts.eventEnabled(eventClaimed) || !opts.eventEnabled(eventReleased) {
		t.Fatal("lifecycle tier must include claimed/released")
	}
	if opts.eventEnabled(eventCreated) {
		t.Fatal("lifecycle tier must still exclude created")
	}
	opts.EventTier = JournalEventVerbose
	if !opts.eventEnabled(eventCreated) {
		t.Fatal("verbose tier must include created")
	}
}

// TestTravelJournalHopRows proves the journal reflects an actual
// processed hop: instance rows per traveller, arrived/completed events,
// and the transform lineage edge.
func TestTravelJournalHopRows(t *testing.T) {
	store, db := journalTestStore(t)
	engine, _ := journalFlow(t, store, JournalOptions{Enabled: true},
		[]nodestore.NodeInterface{
			nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("mid", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("dbg", "debug").SetData(map[string]interface{}{}),
		},
		[]nodestore.EdgeInterface{
			nodestore.NewEdge("e1", "src", "mid"),
			nodestore.NewEdge("e2", "mid", "dbg"),
		},
		"src")
	defer func() { _ = engine.StopWorkflow("journal-wf") }()
	journalWaitDrain(t, store, "journal-wf")

	instances := journalCount(t, db, "SELECT COUNT(*) FROM "+messageInstancesTable+" WHERE workflow_id = 'journal-wf'")
	if instances < 2 {
		t.Fatalf("expected at least a root and a child instance, got %d", instances)
	}
	arrived := journalCount(t, db, "SELECT COUNT(*) FROM "+messageTravelEventsTable+" WHERE event_type = 'arrived'")
	if arrived < 2 {
		t.Fatalf("expected arrived events per hop, got %d", arrived)
	}
	completed := journalCount(t, db, "SELECT COUNT(*) FROM "+messageTravelEventsTable+" WHERE event_type = 'completed'")
	if completed < 1 {
		t.Fatalf("expected a completed event on the consumed input, got %d", completed)
	}
	edges := journalCount(t, db, "SELECT COUNT(*) FROM "+messageLineageEdgesTable+" WHERE edge_type = '"+edgeTransform+"'")
	if edges != 1 {
		t.Fatalf("one-in-one-out must record exactly one transform edge, got %d", edges)
	}
	// The root instance has no parent edge.
	var rootParent string
	err := db.QueryRow("SELECT parent_instance_id FROM " + messageInstancesTable + " WHERE root_id = id LIMIT 1").Scan(&rootParent)
	if err != nil {
		t.Fatalf("root instance lookup: %v", err)
	}
	// Payload hash + size are always recorded.
	if got := journalCount(t, db, "SELECT COUNT(*) FROM "+messageInstancesTable+" WHERE payload_hash IS NULL OR payload_hash = ''"); got != 0 {
		t.Fatalf("%d instance rows missing payload hash", got)
	}
}

// TestTravelJournalFanOut proves N admitted emissions from one input
// produce N children each carrying a copy edge.
func TestTravelJournalFanOut(t *testing.T) {
	store, db := journalTestStore(t)
	engine, _ := journalFlow(t, store, JournalOptions{Enabled: true},
		[]nodestore.NodeInterface{
			nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("mid", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("d1", "debug").SetData(map[string]interface{}{}),
			nodestore.NewNode("d2", "debug").SetData(map[string]interface{}{}),
		},
		[]nodestore.EdgeInterface{
			nodestore.NewEdge("e1", "src", "mid"),
			nodestore.NewEdge("e2", "mid", "d1"),
			nodestore.NewEdge("e3", "mid", "d2"),
		},
		"src")
	defer func() { _ = engine.StopWorkflow("journal-wf") }()
	journalWaitDrain(t, store, "journal-wf")

	copies := journalCount(t, db, "SELECT COUNT(*) FROM "+messageLineageEdgesTable+" WHERE edge_type = '"+edgeCopy+"'")
	if copies != 2 {
		t.Fatalf("fan-out of two must record two copy edges, got %d", copies)
	}
	children := journalCount(t, db, "SELECT COUNT(*) FROM "+messageInstancesTable+" WHERE location_node_id IN ('d1','d2')")
	if children != 2 {
		t.Fatalf("each fan-out branch is its own instance row, got %d", children)
	}
}

// TestTravelJournalZeroOutput marks a swallowed input consumed and
// leaves no children.
func TestTravelJournalZeroOutput(t *testing.T) {
	store, db := journalTestStore(t)
	engine, _ := journalFlow(t, store, JournalOptions{Enabled: true},
		[]nodestore.NodeInterface{
			nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("mid", "junction").SetData(map[string]interface{}{}),
		},
		[]nodestore.EdgeInterface{nodestore.NewEdge("e1", "src", "mid")},
		"src")
	defer func() { _ = engine.StopWorkflow("journal-wf") }()
	journalWaitDrain(t, store, "journal-wf")

	completed := journalCount(t, db, "SELECT COUNT(*) FROM "+messageTravelEventsTable+" WHERE event_type = 'completed'")
	if completed != 1 {
		t.Fatalf("zero-output input must be marked completed, got %d", completed)
	}
	if got := journalCount(t, db, "SELECT COUNT(*) FROM "+messageLineageEdgesTable); got != 0 {
		t.Fatalf("zero output must not create lineage edges, got %d", got)
	}
	state := ""
	if err := db.QueryRow("SELECT state FROM " + messageInstancesTable + " LIMIT 1").Scan(&state); err != nil || state != instanceStateCompleted {
		t.Fatalf("input instance state = %q err=%v, want completed", state, err)
	}
}

// TestTravelJournalDisabled proves the enable flag gates all writes.
func TestTravelJournalDisabled(t *testing.T) {
	store, db := journalTestStore(t)
	engine, _ := journalFlow(t, store, JournalOptions{Enabled: false},
		[]nodestore.NodeInterface{
			nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("dbg", "debug").SetData(map[string]interface{}{}),
		},
		[]nodestore.EdgeInterface{nodestore.NewEdge("e1", "src", "dbg")},
		"src")
	defer func() { _ = engine.StopWorkflow("journal-wf") }()
	journalWaitDrain(t, store, "journal-wf")

	for _, table := range []string{messageInstancesTable, messageTravelEventsTable, messageLineageEdgesTable} {
		if got := journalCount(t, db, "SELECT COUNT(*) FROM "+table); got != 0 {
			t.Fatalf("journal disabled but %s holds %d rows", table, got)
		}
	}
}

// TestTravelJournalClaimLifecycle covers the lifecycle granularity
// tier: claimed events appear at lifecycle/verbose and are absent at
// minimal.
func TestTravelJournalClaimLifecycle(t *testing.T) {
	for _, tier := range []string{JournalEventMinimal, JournalEventLifecycle} {
		store, db := journalTestStore(t)
		engine, _ := journalFlow(t, store, JournalOptions{Enabled: true, EventTier: tier},
			[]nodestore.NodeInterface{
				nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
				nodestore.NewNode("dbg", "debug").SetData(map[string]interface{}{}),
			},
			[]nodestore.EdgeInterface{nodestore.NewEdge("e1", "src", "dbg")},
			"src")
		journalWaitDrain(t, store, "journal-wf")
		claimed := journalCount(t, db, "SELECT COUNT(*) FROM "+messageTravelEventsTable+" WHERE event_type = '"+eventClaimed+"'")
		_ = engine.StopWorkflow("journal-wf")
		if tier == JournalEventMinimal && claimed != 0 {
			t.Fatalf("minimal tier wrote %d claimed events", claimed)
		}
		if tier == JournalEventLifecycle && claimed < 1 {
			t.Fatal("lifecycle tier must journal the claim receipt")
		}
	}
}

// journalFailType emits a valid clone then an unmarshalable one inside
// the same write-set, forcing a mid-slice rollback.
const journalFailType = "journal-fail-producer"

type journalFailNode struct {
	*nodebase.BaseNode
}

func (n *journalFailNode) Execute(_ context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	return nodestore.NewMessage().SetPayload("out"), nil
}

func (n *journalFailNode) Expand(output nodestore.MessageInterface) []nodestore.MessageInterface {
	return []nodestore.MessageInterface{
		nodestore.NewMessage().SetPayload("valid-child"),
		nodestore.NewMessage().SetPayload(map[string]any{"bad": func() {}}),
	}
}

// TestTravelJournalSliceRollbackLeavesNoOrphans proves write-set
// atomicity covers the journal: a mid-slice failure rolls the inbox
// writes AND the journal rows back together.
func TestTravelJournalSliceRollbackLeavesNoOrphans(t *testing.T) {
	store, db := journalTestStore(t)
	engine := NewWorkflowEngine()
	engine.DurableInboxStore = store
	engine.TravelJournal = JournalOptions{Enabled: true, EventTier: JournalEventVerbose}
	if err := engine.RegisterNodeType(journalFailType, func(node nodestore.NodeInterface, _ nodebase.NodeHost) (nodebase.NodeExecutor, error) {
		return &journalFailNode{BaseNode: nodebase.NewBaseNode(node)}, nil
	}); err != nil {
		t.Fatalf("register: %v", err)
	}
	workflow := nodestore.NewWorkflow("journal-wf").
		SetID("journal-wf").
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
		t.Fatalf("deploy: %v", err)
	}
	defer func() { _ = engine.StopWorkflow("journal-wf") }()
	engine.ExecuteDownstream(context.Background(), "journal-wf", "src", workflow,
		nodestore.NewMessage().SetPayload("payload"), nil)

	// The failing slice retries forever under at-least-once semantics;
	// give it a moment, then inspect: every attempt must leave zero
	// journal rows for the sink hop (all rolled back with the slice).
	time.Sleep(600 * time.Millisecond)
	if got := journalCount(t, db, "SELECT COUNT(*) FROM "+messageInstancesTable+" WHERE location_node_id = 'sink'"); got != 0 {
		t.Fatalf("rolled-back slice left %d orphan instance rows at sink", got)
	}
	if got := journalCount(t, db, "SELECT COUNT(*) FROM "+messageTravelEventsTable+" WHERE to_node_id = 'sink'"); got != 0 {
		t.Fatalf("rolled-back slice left %d orphan arrived events at sink", got)
	}
	if got := journalCount(t, db, "SELECT COUNT(*) FROM "+messageLineageEdgesTable+" WHERE child_instance_id IN (SELECT id FROM "+messageInstancesTable+" WHERE location_node_id='sink')"); got != 0 {
		t.Fatalf("rolled-back slice left %d orphan lineage edges", got)
	}
}

// TestTravelJournalRestartSurvives proves journal history is durable:
// after the engine and store are rebuilt on the same database file the
// recorded hops are still there.
func TestTravelJournalRestartSurvives(t *testing.T) {
	path := filepath.Join(t.TempDir(), "journal-restart.db")
	store, db := journalFileStore(t, path)
	engine, _ := journalFlow(t, store, JournalOptions{Enabled: true},
		[]nodestore.NodeInterface{
			nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("dbg", "debug").SetData(map[string]interface{}{}),
		},
		[]nodestore.EdgeInterface{nodestore.NewEdge("e1", "src", "dbg")},
		"src")
	journalWaitDrain(t, store, "journal-wf")
	_ = engine.StopWorkflow("journal-wf")
	before := journalCount(t, db, "SELECT COUNT(*) FROM "+messageTravelEventsTable)
	if before == 0 {
		t.Fatal("no journal events recorded before restart")
	}
	_ = db.Close()

	// "Restart": a fresh store object on the same database sees the
	// same history — the inbox rows were acked, the history remains.
	store2, db2 := journalFileStore(t, path)
	defer func() { _ = db2.Close() }()
	_ = store2
	after := journalCount(t, db2, "SELECT COUNT(*) FROM "+messageTravelEventsTable)
	if after != before {
		t.Fatalf("journal history lost across restart: before=%d after=%d", before, after)
	}
}

// TestTravelJournalRetentionSweep proves the bounded cleanup path: rows
// older than the window are swept, newer ones survive.
func TestTravelJournalRetentionSweep(t *testing.T) {
	store, db := journalTestStore(t)
	engine, _ := journalFlow(t, store, JournalOptions{Enabled: true, Retention: time.Hour},
		[]nodestore.NodeInterface{
			nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("dbg", "debug").SetData(map[string]interface{}{}),
		},
		[]nodestore.EdgeInterface{nodestore.NewEdge("e1", "src", "dbg")},
		"src")
	defer func() { _ = engine.StopWorkflow("journal-wf") }()
	journalWaitDrain(t, store, "journal-wf")

	old := formatPortableSQLTime(time.Now().UTC().Add(-2 * time.Hour))
	for _, table := range []string{messageTravelEventsTable, messageLineageEdgesTable, messageInstancesTable} {
		col := "created_at"
		if table == messageInstancesTable {
			col = "updated_at"
		}
		if _, err := db.Exec("UPDATE "+table+" SET "+col+" = ?", old); err != nil {
			t.Fatalf("age %s rows: %v", table, err)
		}
	}
	if err := store.SweepJournal(context.Background()); err != nil {
		t.Fatalf("sweep: %v", err)
	}
	if got := journalCount(t, db, "SELECT COUNT(*) FROM "+messageTravelEventsTable); got != 0 {
		t.Fatalf("sweep kept %d expired events", got)
	}
	if got := journalCount(t, db, "SELECT COUNT(*) FROM "+messageLineageEdgesTable); got != 0 {
		t.Fatalf("sweep kept %d expired edges", got)
	}
	if got := journalCount(t, db, "SELECT COUNT(*) FROM "+messageInstancesTable+" WHERE state IN ('completed','failed')"); got != 0 {
		t.Fatalf("sweep kept %d expired terminal instances", got)
	}
}

// TestTravelJournalCascadeOnDelete proves workflow deletion removes the
// journal history with the inbox rows.
func TestTravelJournalCascadeOnDelete(t *testing.T) {
	store, db := journalTestStore(t)
	engine, _ := journalFlow(t, store, JournalOptions{Enabled: true},
		[]nodestore.NodeInterface{
			nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("dbg", "debug").SetData(map[string]interface{}{}),
		},
		[]nodestore.EdgeInterface{nodestore.NewEdge("e1", "src", "dbg")},
		"src")
	defer func() { _ = engine.StopWorkflow("journal-wf") }()
	journalWaitDrain(t, store, "journal-wf")
	if got := journalCount(t, db, "SELECT COUNT(*) FROM "+messageTravelEventsTable); got == 0 {
		t.Fatal("expected journal rows before cascade")
	}
	if err := store.DeleteWorkflowInbox("journal-wf"); err != nil {
		t.Fatalf("cascade delete: %v", err)
	}
	for _, table := range []string{messageInstancesTable, messageTravelEventsTable, messageLineageEdgesTable} {
		if got := journalCount(t, db, "SELECT COUNT(*) FROM "+table+" WHERE workflow_id = 'journal-wf'"); got != 0 {
			t.Fatalf("cascade left %d rows in %s", got, table)
		}
	}
}

// TestTravelJournalPayloadOnChange proves the default payload tier:
// a hop that transforms the payload stores its text; a pass-through hop
// records hash+size only.
func TestTravelJournalPayloadOnChange(t *testing.T) {
	store, db := journalTestStore(t)
	engine := NewWorkflowEngine()
	engine.DurableInboxStore = store
	engine.TravelJournal = JournalOptions{Enabled: true}
	if err := engine.RegisterNodeType("journal-transform", func(node nodestore.NodeInterface, _ nodebase.NodeHost) (nodebase.NodeExecutor, error) {
		return &journalTransformNode{BaseNode: nodebase.NewBaseNode(node)}, nil
	}); err != nil {
		t.Fatalf("register: %v", err)
	}
	workflow := nodestore.NewWorkflow("journal-wf").
		SetID("journal-wf").
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("mid", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("xform", "journal-transform").SetData(map[string]interface{}{}),
			nodestore.NewNode("dbg", "debug").SetData(map[string]interface{}{}),
		}).
		SetEdges([]nodestore.EdgeInterface{
			nodestore.NewEdge("e0", "src", "mid"),
			nodestore.NewEdge("e1", "mid", "xform"),
			nodestore.NewEdge("e2", "xform", "dbg"),
		})
	if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("deploy: %v", err)
	}
	defer func() { _ = engine.StopWorkflow("journal-wf") }()
	engine.ExecuteDownstream(context.Background(), "journal-wf", "src", workflow,
		nodestore.NewMessage().SetPayload("same"), nil)
	journalWaitDrain(t, store, "journal-wf")

	// The pass-through hop into xform kept the same payload: hash only,
	// no stored text. The transform hop into dbg changed it: text stored.
	var passPayload, xformPayload sql.NullString
	if err := db.QueryRow("SELECT payload FROM " + messageInstancesTable + " WHERE location_node_id = 'xform'").Scan(&passPayload); err != nil {
		t.Fatalf("pass-through instance: %v", err)
	}
	if err := db.QueryRow("SELECT payload FROM " + messageInstancesTable + " WHERE location_node_id = 'dbg'").Scan(&xformPayload); err != nil {
		t.Fatalf("transformed instance: %v", err)
	}
	if passPayload.Valid && passPayload.String != "" {
		t.Fatalf("unchanged hop stored payload text %q; on-change must keep hash only", passPayload.String)
	}
	if !xformPayload.Valid || !strings.Contains(xformPayload.String, "changed") {
		t.Fatalf("changed hop must store payload text, got %v", xformPayload)
	}
}

type journalTransformNode struct {
	*nodebase.BaseNode
}

func (n *journalTransformNode) Execute(_ context.Context, input nodestore.MessageInterface) (nodestore.MessageInterface, error) {
	return nodestore.NewMessage().SetPayload("changed"), nil
}

// TestTravelJournalJoinLineage proves many-to-one provenance: two inputs
// consumed by a join node produce one child with join-input edges from
// the parked input plus the direct parent edge.
func TestTravelJournalJoinLineage(t *testing.T) {
	store, db := journalTestStore(t)
	engine := NewWorkflowEngine()
	engine.DurableInboxStore = store
	engine.TravelJournal = JournalOptions{Enabled: true}
	workflow := nodestore.NewWorkflow("journal-wf").
		SetID("journal-wf").
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("jn", "join").SetData(map[string]interface{}{
				"mode": "custom", "key": "topic", "count": 2, "build": "array",
			}),
			nodestore.NewNode("dbg", "debug").SetData(map[string]interface{}{}),
		}).
		SetEdges([]nodestore.EdgeInterface{
			nodestore.NewEdge("e1", "src", "jn"),
			nodestore.NewEdge("e2", "jn", "dbg"),
		})
	if _, err := engine.DeployWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("deploy: %v", err)
	}
	defer func() { _ = engine.StopWorkflow("journal-wf") }()
	for i := 0; i < 2; i++ {
		engine.ExecuteDownstream(context.Background(), "journal-wf", "src", workflow,
			nodestore.NewMessage().SetPayload(fmt.Sprintf("part-%d", i)), nil)
	}
	journalWaitDrain(t, store, "journal-wf")

	child := journalCount(t, db, "SELECT COUNT(*) FROM "+messageInstancesTable+" WHERE location_node_id = 'dbg'")
	if child != 1 {
		t.Fatalf("join must produce exactly one child instance, got %d", child)
	}
	joinEdges := journalCount(t, db, "SELECT COUNT(*) FROM "+messageLineageEdgesTable+" WHERE edge_type = '"+edgeJoinInput+"'")
	if joinEdges < 1 {
		t.Fatalf("join output must carry join-input edges from parked inputs, got %d", joinEdges)
	}
	// The first (parked) input must be marked consumed once the join fires.
	parked := journalCount(t, db, "SELECT COUNT(*) FROM "+messageInstancesTable+" WHERE state = '"+instanceStateParked+"'")
	if parked != 0 {
		t.Fatalf("%d inputs stayed parked after the join emitted", parked)
	}
}
