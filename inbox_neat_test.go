package noderunner_test

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	_ "github.com/dracory/nodebase/builtin"
	nodefile "github.com/dracory/nodebase/file"
	"github.com/dracory/nodebase/filein"
	. "github.com/dracory/noderun"
	nodestore "github.com/dracory/nodestore"
)

// neatInboxTestStore builds a NeatInboxStore on a private in-memory
// SQLite DB — the same *sql.DB an entitystore would use in production.
func neatInboxTestStore(t *testing.T) *NeatInboxStore {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	// A pooled sqlite :memory: opens a fresh empty database per
	// connection — pin to one so every call sees the same tables.
	db.SetMaxOpenConns(1)
	store, err := NewNeatInboxStore(db)
	if err != nil {
		t.Fatalf("NewNeatInboxStore: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return store
}

// TestNeatInboxStoreRoundtrip covers save/load ordering (sequence defines
// per-node FIFO at persist time), payload roundtrip with lineage, and
// the delete ack.
func TestNeatInboxStoreRoundtrip(t *testing.T) {
	store := neatInboxTestStore(t)

	for _, p := range []string{"one", "two", "three"} {
		err := store.SaveInboxItem(&DurableInboxItem{
			WorkflowID: "wf",
			NodeID:     "n1",
			Payload: nodestore.NewMessage().
				SetID("msg-" + p).
				SetPayload(p).
				SetMetadata(map[string]interface{}{"parentMsgId": "parent-" + p}),
		})
		if err != nil {
			t.Fatalf("save %q: %v", p, err)
		}
	}
	// A row for a different workflow/node must not leak into the load.
	_ = store.SaveInboxItem(&DurableInboxItem{
		WorkflowID: "other", NodeID: "n1",
		Payload: nodestore.NewMessage().SetPayload("stray"),
	})

	rows, err := store.LoadInbox("wf")
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("expected 3 rows, got %d", len(rows))
	}
	for i, want := range []string{"one", "two", "three"} {
		if got := rows[i].Payload.GetPayload(); got != want {
			t.Fatalf("row %d payload = %v, want %q", i, got, want)
		}
		if rows[i].Payload.GetID() != "msg-"+want {
			t.Fatalf("row %d lost envelope id: %q", i, rows[i].Payload.GetID())
		}
		if rows[i].Payload.GetMetadata()["parentMsgId"] != "parent-"+want {
			t.Fatalf("row %d lost lineage metadata", i)
		}
		if rows[i].Sequence <= 0 {
			t.Fatalf("row %d has no sequence", i)
		}
	}

	if err := store.DeleteInboxItem("wf", rows[0].ID); err != nil {
		t.Fatalf("delete: %v", err)
	}
	rows, _ = store.LoadInbox("wf")
	if len(rows) != 2 || rows[0].Payload.GetPayload() != "two" {
		t.Fatalf("delete ack left wrong rows: %+v", rows)
	}
}

// TestBinaryPayloadDurableRoundTripFileOutput proves the contract end to
// end at the durable-handoff boundary: a fileIn binary payload keeps its
// bytes and []byte type through the SQL inbox, and file output writes those
// original bytes rather than their base64 text representation.
func TestBinaryPayloadDurableRoundTripFileOutput(t *testing.T) {
	ctx := context.Background()
	store := neatInboxTestStore(t)
	dir := t.TempDir()
	sourcePath := filepath.Join(dir, "input.bin")
	targetPath := filepath.Join(dir, "output.bin")
	original := []byte{0, 1, 2, 0xff, 'P', 'D', 'F'}
	if err := os.WriteFile(sourcePath, original, 0644); err != nil {
		t.Fatal(err)
	}

	producer := filein.NewFileInNode(
		nodestore.NewNode("read", "fileIn"),
		&filein.FileInConfig{Filename: sourcePath, Format: "binary"},
		nil,
	)
	produced, err := producer.Execute(ctx, nodestore.NewMessage())
	if err != nil {
		t.Fatalf("fileIn execute: %v", err)
	}
	if payload, ok := produced.GetPayload().([]byte); !ok || !bytes.Equal(payload, original) {
		t.Fatalf("fileIn produced %T %#v", produced.GetPayload(), produced.GetPayload())
	}

	// First cross the nodestore/entitystore boundary exactly as durable
	// workflow state does.
	entityStore := resumeTestStore(t)
	if err := entityStore.MessageCreate(ctx, produced); err != nil {
		t.Fatalf("entitystore message create: %v", err)
	}
	persisted, err := entityStore.MessageFindByID(ctx, produced.GetID())
	if err != nil {
		t.Fatalf("entitystore message find: %v", err)
	}
	if persisted == nil {
		t.Fatal("entitystore message find returned a nil message")
	}
	if payload, ok := persisted.GetPayload().([]byte); !ok || !bytes.Equal(payload, original) {
		t.Fatalf("entitystore recovered %T %#v", persisted.GetPayload(), persisted.GetPayload())
	}

	// Then cross the durable SQL inbox boundary with the entitystore-
	// recovered message before the file output consumes it.
	item := &DurableInboxItem{WorkflowID: "wf", NodeID: "write", Payload: persisted}
	if err := store.SaveInboxItem(item); err != nil {
		t.Fatalf("save inbox item: %v", err)
	}
	rows, err := store.LoadInbox("wf")
	if err != nil {
		t.Fatalf("load inbox: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("expected 1 row, got %d", len(rows))
	}
	recovered, ok := rows[0].Payload.GetPayload().([]byte)
	if !ok {
		t.Fatalf("recovered payload is %T, want []byte", rows[0].Payload.GetPayload())
	}
	if !bytes.Equal(recovered, original) {
		t.Fatalf("recovered bytes = %v, want %v", recovered, original)
	}

	writer := nodefile.NewFileNode(
		nodestore.NewNode("write", "file"),
		&nodefile.FileConfig{Filename: targetPath},
		nil,
	)
	if _, err := writer.Execute(ctx, rows[0].Payload); err != nil {
		t.Fatalf("file execute: %v", err)
	}
	written, err := os.ReadFile(targetPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(written, original) {
		t.Fatalf("written bytes = %v, want original %v (not base64 text)", written, original)
	}
}

// TestNeatInboxStoreClaimSemantics is the two-runner contract at store
// level: a live claim excludes other runners, the claimant still sees
// its own rows (LoadInboxFor), and an expired claim becomes claimable
// again — at-least-once, no double delivery.
func TestNeatInboxStoreClaimSemantics(t *testing.T) {
	store := neatInboxTestStore(t)
	item := &DurableInboxItem{
		WorkflowID: "wf", NodeID: "n1",
		Payload: nodestore.NewMessage().SetPayload("work"),
	}
	if err := store.SaveInboxItem(item); err != nil {
		t.Fatal(err)
	}

	// Runner A claims with a long TTL — runner B must not see or take it.
	claimed, err := store.ClaimInboxItem("wf", item.ID, "runner-A", time.Hour)
	if err != nil || !claimed {
		t.Fatalf("runner A claim failed: claimed=%v err=%v", claimed, err)
	}
	if claimed, _ := store.ClaimInboxItem("wf", item.ID, "runner-B", time.Hour); claimed {
		t.Fatal("runner B claimed a live row owned by runner A")
	}
	if rows, _ := store.LoadInbox("wf"); len(rows) != 0 {
		t.Fatalf("live-claimed row visible to agnostic load: %d", len(rows))
	}
	if rows, _ := store.LoadInboxFor("wf", "runner-B"); len(rows) != 0 {
		t.Fatalf("live-claimed row visible to runner B: %d", len(rows))
	}
	if rows, _ := store.LoadInboxFor("wf", "runner-A"); len(rows) != 1 {
		t.Fatalf("runner A cannot see its own claimed row: %d", len(rows))
	}
	// Re-claim by the owner succeeds (idempotent drain).
	if claimed, _ := store.ClaimInboxItem("wf", item.ID, "runner-A", time.Hour); !claimed {
		t.Fatal("owner re-claim failed")
	}
}

// TestNeatInboxStoreClaimExpiry simulates runner A dying mid-process:
// its short-TTL claim expires and runner B takes the row over.
func TestNeatInboxStoreClaimExpiry(t *testing.T) {
	store := neatInboxTestStore(t)
	item := &DurableInboxItem{
		WorkflowID: "wf", NodeID: "n1",
		Payload: nodestore.NewMessage().SetPayload("orphan"),
	}
	if err := store.SaveInboxItem(item); err != nil {
		t.Fatal(err)
	}
	// A claims with a 1s TTL, then "dies" (no ack).
	claimed, err := store.ClaimInboxItem("wf", item.ID, "runner-A", time.Second)
	if err != nil || !claimed {
		t.Fatalf("runner A claim failed: %v", err)
	}
	// Before expiry the row is invisible to B.
	if rows, _ := store.LoadInboxFor("wf", "runner-B"); len(rows) != 0 {
		t.Fatal("unexpired claim visible to runner B")
	}
	time.Sleep(2200 * time.Millisecond) // let CURRENT_TIMESTAMP pass the TTL
	// After expiry B sees it and the conditional UPDATE hands it over.
	if rows, _ := store.LoadInboxFor("wf", "runner-B"); len(rows) != 1 {
		t.Fatal("expired claim not visible to runner B")
	}
	if claimed, _ := store.ClaimInboxItem("wf", item.ID, "runner-B", time.Hour); !claimed {
		t.Fatal("runner B could not take over expired claim")
	}
	if claimed, _ := store.ClaimInboxItem("wf", item.ID, "runner-A", time.Hour); claimed {
		t.Fatal("dead runner A reclaimed an item now owned by B")
	}
}

// TestAlwaysPersistedHop verifies durable-by-default: with a
// DurableInboxStore configured, a hop between nodes with NO
// inboxDurable flags is persisted and acked — the memory inbox is only
// a cache.
func TestAlwaysPersistedHop(t *testing.T) {
	ctx := context.Background()
	store := neatInboxTestStore(t)
	engine := NewEngine()
	engine.DurableInboxStore = store

	workflow := nodestore.NewWorkflow("always-persist").
		SetID("always-persist").
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("src", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("dbg", "debug").SetData(map[string]interface{}{}), // no inboxDurable flag
		}).
		SetEdges([]nodestore.EdgeInterface{
			nodestore.NewEdge("e1", "src", "dbg"),
		})
	if _, err := engine.DeployWorkflow(ctx, workflow, nil); err != nil {
		t.Fatalf("deploy: %v", err)
	}
	engine.ExecuteDownstream(ctx, "always-persist", "src", workflow,
		nodestore.NewMessage().SetPayload("hop"), nil)

	values := waitForDebugValues(engine, "always-persist", 1, 3*time.Second)
	if len(values) == 0 {
		t.Fatal("message not delivered")
	}
	// The hop row was persisted and acked — nothing survives in the
	// store of record after successful delivery.
	if rows, _ := store.LoadInbox("always-persist"); len(rows) != 0 {
		t.Fatalf("%d unacked inbox row(s) after delivery", len(rows))
	}
}

// TestRestartDeliversDeadRunnersClaimedRow is the kill-and-restart /
// two-runner acceptance test in one: a row claimed by dead runner A
// (claim expired) is drained by runner B's fresh engine over the same
// DB — delivered exactly once and acked.
func TestRestartDeliversDeadRunnersClaimedRow(t *testing.T) {
	ctx := context.Background()
	store := neatInboxTestStore(t)
	nodeStore := resumeTestStore(t) // entitystore on its own DB

	workflow := nodestore.NewWorkflow("handoff").
		SetID("handoff").
		SetDeployed(true).
		SetNodes([]nodestore.NodeInterface{
			nodestore.NewNode("mid", "junction").SetData(map[string]interface{}{}),
			nodestore.NewNode("dbg", "debug").SetData(map[string]interface{}{}),
		}).
		SetEdges([]nodestore.EdgeInterface{
			nodestore.NewEdge("e1", "mid", "dbg"),
		})
	if err := nodeStore.WorkflowCreate(ctx, workflow); err != nil {
		t.Fatal(err)
	}

	// The crash leftover: runner A persisted the hop AND claimed it,
	// then died mid-process — the claim expires quickly.
	item := &DurableInboxItem{
		WorkflowID: "handoff", NodeID: "mid",
		Payload:    nodestore.NewMessage().SetPayload("deliver-me"),
		EnqueuedAt: time.Now(),
	}
	if err := store.SaveInboxItem(item); err != nil {
		t.Fatal(err)
	}
	claimed, err := store.ClaimInboxItem("handoff", item.ID, "runner-A-dead", time.Second)
	if err != nil || !claimed {
		t.Fatalf("seed claim failed: %v", err)
	}
	time.Sleep(2200 * time.Millisecond) // claim expires per the DB clock
	if rows, err := store.LoadInboxFor("handoff", "runner-B"); err != nil || len(rows) != 1 {
		t.Fatalf("pre-resume load: rows=%d err=%v", len(rows), err)
	}

	// Runner B mounts: fresh engine on the same inbox DB.
	engineB := NewEngine()
	engineB.RunnerID = "runner-B"
	engineB.DurableInboxStore = store
	if errs := engineB.ResumeDeployed(ctx, nodeStore); len(errs) != 0 {
		t.Fatalf("resume: %v", errs)
	}

	values := waitForDebugValues(engineB, "handoff", 1, 4*time.Second)
	if len(values) == 0 {
		_, _, events, _ := engineB.GetWorkflowSnapshot("handoff", 0)
		for _, ev := range events {
			t.Logf("event %s %s %s", ev.Level, ev.NodeID, ev.Message)
		}
		t.Fatal("dead runner's claimed row was not delivered after takeover")
	}
	if !strings.Contains(values[0], "deliver-me") {
		t.Fatalf("unexpected payload: %q", values[0])
	}
	if rows, _ := store.LoadInbox("handoff"); len(rows) != 0 {
		t.Fatalf("row not acked after delivery: %d left", len(rows))
	}
	// Delivered exactly once — no duplicate after the drain settles.
	if got := waitForDebugValues(engineB, "handoff", 2, 300*time.Millisecond); len(got) != 1 {
		t.Fatalf("double delivery detected: %v", got)
	}
}

// TestNeatInboxStoreExistingReleasedShape verifies the migration
// against a table created in the released shape: seq was the identity
// primary key and the claim columns already exist. The constructor must
// adopt the table, assign ids, rename seq to sequence, and save/claim
// must continue to work.
func TestNeatInboxStoreExistingReleasedShape(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	defer func() { _ = db.Close() }()

	_, err = db.Exec(`CREATE TABLE node_inbox_messages (
		seq INTEGER PRIMARY KEY AUTOINCREMENT,
		workflow_id TEXT NOT NULL,
		node_id TEXT NOT NULL,
		payload TEXT NOT NULL,
		status TEXT,
		claimed_by TEXT,
		claimed_at TEXT,
		claim_expires_at TEXT,
		enqueued_at DATETIME
	)`)
	if err != nil {
		t.Fatalf("create released-shape inbox table: %v", err)
	}
	// One pre-existing row proves the migration preserves payloads and
	// ordering values: it must come back with sequence 1 and a freshly
	// assigned id.
	if _, err := db.Exec(`INSERT INTO node_inbox_messages (workflow_id, node_id, payload, enqueued_at) VALUES ('pre', 'node', '{"id":"pre-msg","payload":"pre-existing"}', '2026-01-01 00:00:00')`); err != nil {
		t.Fatalf("seed released-shape row: %v", err)
	}

	store, err := NewNeatInboxStore(db)
	if err != nil {
		t.Fatalf("adopt released-shape inbox table: %v", err)
	}
	item := &DurableInboxItem{
		WorkflowID: "released-wf",
		NodeID:     "node",
		Payload:    nodestore.NewMessage().SetID("released-msg").SetPayload("released-shape"),
	}
	if err := store.SaveInboxItem(item); err != nil {
		t.Fatalf("save into released-shape table: %v", err)
	}
	if item.Sequence <= 0 {
		t.Fatalf("sequence was not assigned from existing identity column: %d", item.Sequence)
	}
	migrated, err := store.LoadInbox("pre")
	if err != nil || len(migrated) != 1 {
		t.Fatalf("migrated row load: rows=%d err=%v", len(migrated), err)
	}
	if migrated[0].Sequence != 1 {
		t.Fatalf("migrated row sequence = %d, want the preserved 1", migrated[0].Sequence)
	}
	if migrated[0].ID == "" {
		t.Fatal("migrated row has no assigned id")
	}
	if migrated[0].Payload.GetPayload() != "pre-existing" {
		t.Fatalf("migrated row payload = %v", migrated[0].Payload.GetPayload())
	}
	claimed, err := store.ClaimInboxItem("released-wf", item.ID, "runner-released", time.Minute)
	if err != nil || !claimed {
		t.Fatalf("claim in released-shape table: claimed=%v err=%v", claimed, err)
	}
}

// TestNeatInboxStoreSequenceMonotonicFIFO pins the ordering contract:
// sequences are database-assigned, strictly increasing even across
// deletes (no recycled sequence may reorder a newer row ahead of an
// older survivor), and LoadInbox returns rows in sequence order.
func TestNeatInboxStoreSequenceMonotonicFIFO(t *testing.T) {
	store := neatInboxTestStore(t)
	save := func(payload string) *DurableInboxItem {
		item := &DurableInboxItem{
			WorkflowID: "fifo",
			NodeID:     "n",
			Payload:    nodestore.NewMessage().SetPayload(payload),
		}
		if err := store.SaveInboxItem(item); err != nil {
			t.Fatalf("save %q: %v", payload, err)
		}
		if item.ID == "" || item.Sequence <= 0 {
			t.Fatalf("save %q returned id=%q sequence=%d", payload, item.ID, item.Sequence)
		}
		return item
	}
	first := save("first")
	second := save("second")
	if second.Sequence <= first.Sequence {
		t.Fatalf("sequences not increasing: %d then %d", first.Sequence, second.Sequence)
	}

	// Deleting the lowest sequence must not let the next insert reuse
	// it.
	if err := store.DeleteInboxItem("fifo", first.ID); err != nil {
		t.Fatalf("delete first: %v", err)
	}
	third := save("third")
	if third.Sequence <= second.Sequence {
		t.Fatalf("post-delete insert recycled sequence: %d <= %d", third.Sequence, second.Sequence)
	}

	rows, err := store.LoadInbox("fifo")
	if err != nil || len(rows) != 2 {
		t.Fatalf("load: rows=%d err=%v", len(rows), err)
	}
	if rows[0].Sequence >= rows[1].Sequence {
		t.Fatalf("load not sequence-ordered: %d then %d", rows[0].Sequence, rows[1].Sequence)
	}
	if rows[0].Payload.GetPayload() != "second" || rows[1].Payload.GetPayload() != "third" {
		t.Fatalf("load not FIFO: %q then %q", rows[0].Payload.GetPayload(), rows[1].Payload.GetPayload())
	}
}

// TestNeatInboxStoreSequenceFIFOTwoStores is the acceptance-criterion
// test: two store instances on one database interleave writes
// concurrently, and the drain order is the database-assigned sequence
// order, never the UUIDv7 id order — proven by rewriting one id to a value that sorts
// first and showing the drain is unchanged.
func TestNeatInboxStoreSequenceFIFOTwoStores(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fifo.db")
	db, err := sql.Open("sqlite", "file:"+filepath.ToSlash(path)+"?_pragma=busy_timeout(5000)")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	storeA, err := NewNeatInboxStore(db)
	if err != nil {
		t.Fatalf("store A: %v", err)
	}
	storeB, err := NewNeatInboxStore(db)
	if err != nil {
		t.Fatalf("store B: %v", err)
	}

	var wg sync.WaitGroup
	for _, pair := range [][2]*NeatInboxStore{{storeA, storeB}, {storeB, storeA}} {
		for i, store := range pair {
			wg.Add(1)
			go func(store *NeatInboxStore, i int) {
				defer wg.Done()
				for n := 0; n < 10; n++ {
					item := &DurableInboxItem{
						WorkflowID: "fifo",
						NodeID:     "n",
						Payload:    nodestore.NewMessage().SetPayload(fmt.Sprintf("w%d-%d", i, n)),
					}
					_ = store.SaveInboxItem(item)
				}
			}(store, i)
		}
	}
	wg.Wait()

	// Distinct assigned ids prove both neat Create calls generated UUIDs;
	// sequences must be a permutation of 1..40 (unique, gap-free or
	// not).
	rows, err := storeA.LoadInbox("fifo")
	if err != nil || len(rows) != 40 {
		t.Fatalf("load: rows=%d err=%v", len(rows), err)
	}
	seqs := map[int64]bool{}
	ids := map[string]bool{}
	for i, row := range rows {
		if row.ID == "" || ids[row.ID] {
			t.Fatalf("row %d id missing or duplicated: %q", i, row.ID)
		}
		ids[row.ID] = true
		if seqs[row.Sequence] {
			t.Fatalf("row %d duplicated sequence %d", i, row.Sequence)
		}
		seqs[row.Sequence] = true
		if i > 0 && row.Sequence < rows[i-1].Sequence {
			t.Fatalf("load not sequence-ascending: %d then %d", rows[i-1].Sequence, row.Sequence)
		}
	}

	// Rewrite the last row's id to a string sorting before every UUIDv7.
	// If the drain keyed on id, this row would jump to the front; keyed
	// on sequence it must stay last.
	if _, err := db.Exec("UPDATE node_inbox_messages SET id = '00000000-early' WHERE sequence = ?", rows[39].Sequence); err != nil {
		t.Fatalf("rewrite id: %v", err)
	}
	after, err := storeA.LoadInbox("fifo")
	if err != nil || len(after) != 40 {
		t.Fatalf("reload: rows=%d err=%v", len(after), err)
	}
	for i := range after {
		if after[i].Sequence != rows[i].Sequence {
			t.Fatalf("drain order changed with an id rewrite at position %d", i)
		}
	}
	if after[39].ID != "00000000-early" {
		t.Fatalf("rewritten id not observed on last row: %q", after[39].ID)
	}
}
