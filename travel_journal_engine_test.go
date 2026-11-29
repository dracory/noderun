package noderunner

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync"
	"testing"

	"github.com/dracory/entitystore"
	"github.com/dracory/nodebase"
	nodestore "github.com/dracory/nodestore"
	_ "modernc.org/sqlite"
)

func journalIsolationWorkflow(id string, enabled bool) nodestore.WorkflowInterface {
	return nodestore.NewWorkflow(id).
		SetID(id).
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("dbg", "debug").SetData(map[string]interface{}{}),
		}).
		SetEdges([]nodestore.EdgeInterface{
			nodestore.NewEdge("e-src-dbg", "src", "dbg"),
		}).
		SetView(map[string]any{"journalEnabled": enabled})
}

func TestJournalRuntimeViewsIsolatedPerWorkflow(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "journal-isolation.db")
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(dbPath)+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	entityStore, err := entitystore.NewStore(entitystore.NewStoreOptions{
		DB:                 db,
		EntityTableName:    "node_entity",
		AttributeTableName: "node_attribute",
		AutomigrateEnabled: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	inboxStore := nodestore.NewEntityInboxStore(entityStore, db, "sqlite")

	engine := NewWorkflowEngine()
	engine.DurableInboxStore = inboxStore
	enabledWorkflow := journalIsolationWorkflow("wf-journal-enabled", true)
	disabledWorkflow := journalIsolationWorkflow("wf-journal-disabled", false)

	enabledRuntime := engine.newJournalRuntime(enabledWorkflow)
	disabledRuntime := engine.newJournalRuntime(disabledWorkflow)
	if enabledRuntime == nil || !enabledRuntime.enabled() {
		t.Fatal("enabled workflow did not produce an enabled journal runtime")
	}
	if disabledRuntime == nil || disabledRuntime.enabled() {
		t.Fatal("disabled workflow did not produce a disabled journal runtime view")
	}
	if inboxStore.JournalOptions().Enabled {
		t.Fatal("per-traversal journal runtimes mutated the shared base store")
	}

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		engine.ExecuteDownstream(context.Background(), enabledWorkflow.GetID(), "src", enabledWorkflow,
			nodestore.NewMessage().SetPayload("enabled"), nil)
	}()
	go func() {
		defer wg.Done()
		engine.ExecuteDownstream(context.Background(), disabledWorkflow.GetID(), "src", disabledWorkflow,
			nodestore.NewMessage().SetPayload("disabled"), nil)
	}()
	wg.Wait()

	enabledInstances, err := entityStore.EntityListByAttribute(context.Background(), "noderun_journal_instance", "workflow_id", enabledWorkflow.GetID())
	if err != nil {
		t.Fatalf("list enabled journal instances: %v", err)
	}
	if len(enabledInstances) == 0 {
		t.Fatal("enabled workflow wrote no journal instances")
	}
	disabledInstances, err := entityStore.EntityListByAttribute(context.Background(), "noderun_journal_instance", "workflow_id", disabledWorkflow.GetID())
	if err != nil {
		t.Fatalf("list disabled journal instances: %v", err)
	}
	if len(disabledInstances) != 0 {
		t.Fatalf("disabled workflow wrote %d journal instances", len(disabledInstances))
	}
}

func TestDeriveIdentityRuleMatrix(t *testing.T) {
	tests := []struct {
		name    string
		inputs  int
		outputs int
		want    string
	}{
		{name: "trigger root", inputs: 0, outputs: 1, want: "root"},
		{name: "one to one", inputs: 1, outputs: 1, want: edgeTransform},
		{name: "fan out", inputs: 1, outputs: 3, want: edgeCopy},
		{name: "zero output consumed", inputs: 1, outputs: 0, want: "consumed"},
		{name: "join", inputs: 3, outputs: 1, want: edgeJoinInput},
		{name: "no input remains root", inputs: 0, outputs: 0, want: "root"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := deriveIdentityRule(tt.inputs, tt.outputs); got != tt.want {
				t.Fatalf("deriveIdentityRule(%d,%d) = %q, want %q", tt.inputs, tt.outputs, got, tt.want)
			}
		})
	}
}

func TestStampChildTravellerMatrix(t *testing.T) {
	input := nodestore.NewMessage().SetID("envelope-in")
	nodestore.SetTravelInstanceID(input, "travel-in")

	tests := []struct {
		name         string
		rule         string
		wantInstance string
		wantParent   string
		fresh        bool
	}{
		{name: "one to one keeps logical instance", rule: edgeTransform, wantInstance: "travel-in", wantParent: "travel-in"},
		{name: "fan out gets fresh child", rule: edgeCopy, wantParent: "travel-in", fresh: true},
		{name: "join gets fresh child", rule: edgeJoinInput, wantParent: "travel-in", fresh: true},
		{name: "root gets fresh child", rule: "root", fresh: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			child := nodebase.ClonePayload(input)
			envelopeID := child.GetID()
			inputID := "travel-in"
			if tt.rule == "root" {
				inputID = ""
			}
			stampChildTraveller(child, tt.rule, inputID)
			if child.GetID() != envelopeID {
				t.Fatal("traveller identity stamping changed the delivery envelope ID")
			}
			if tt.fresh {
				if nodestore.TravelInstanceID(child) == "" || nodestore.TravelInstanceID(child) == "travel-in" {
					t.Fatalf("fresh child traveller ID = %q", nodestore.TravelInstanceID(child))
				}
			} else if got := nodestore.TravelInstanceID(child); got != tt.wantInstance {
				t.Fatalf("child traveller ID = %q, want %q", got, tt.wantInstance)
			}
			if got := nodestore.TravelParentInstanceID(child); got != tt.wantParent {
				t.Fatalf("child traveller parent = %q, want %q", got, tt.wantParent)
			}
		})
	}
}
