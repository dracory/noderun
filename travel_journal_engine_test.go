package noderunner

import (
	"context"
	"database/sql"
	"path/filepath"
	"sync"
	"testing"

	"github.com/dracory/entitystore"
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
