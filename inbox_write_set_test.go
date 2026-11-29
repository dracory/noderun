package noderunner_test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	. "github.com/dracory/noderun"
	"github.com/dracory/nodestore"
)

func seedWriteSetRow(t *testing.T, store *NeatInboxStore, workflowID, nodeID, messageID string) *DurableInboxItem {
	t.Helper()
	item := &DurableInboxItem{
		WorkflowID: workflowID,
		NodeID:     nodeID,
		Payload:    nodestore.NewMessage().SetID(messageID).SetPayload(messageID),
		EnqueuedAt: time.Now().UTC(),
	}
	if err := store.SaveInboxItem(item); err != nil {
		t.Fatalf("seed inbox row: %v", err)
	}
	if item.Sequence <= 0 {
		t.Fatal("seed inbox row did not receive a sequence")
	}
	return item
}

// TestInboxWriteSetCommit verifies the atomic write-side primitive used by
// the engine: downstream insert, claim confirmation and ack delete commit as
// one unit after node execution has already finished.
func TestInboxWriteSetCommit(t *testing.T) {
	store := neatInboxTestStore(t)
	source := seedWriteSetRow(t, store, "wf", "source", "source-message")
	claimed, err := store.ClaimInboxItem("wf", source.ID, "runner-a", time.Minute)
	if err != nil || !claimed {
		t.Fatalf("claim source: claimed=%v err=%v", claimed, err)
	}

	writeSet, err := store.BeginInboxWriteSet(context.Background())
	if err != nil {
		t.Fatalf("begin write-set: %v", err)
	}
	downstream := &DurableInboxItem{
		WorkflowID: "wf",
		NodeID:     "downstream",
		Payload:    nodestore.NewMessage().SetID("downstream-message").SetPayload("downstream"),
		EnqueuedAt: time.Now().UTC(),
	}
	if err := writeSet.SaveInboxItem(downstream); err != nil {
		t.Fatalf("write downstream row: %v", err)
	}
	confirmed, err := writeSet.ConfirmInboxClaim("wf", source.ID, "runner-a", time.Minute)
	if err != nil || !confirmed {
		t.Fatalf("confirm claim: confirmed=%v err=%v", confirmed, err)
	}
	if err := writeSet.DeleteInboxItem("wf", source.ID); err != nil {
		t.Fatalf("ack source row: %v", err)
	}
	if err := writeSet.Commit(); err != nil {
		t.Fatalf("commit write-set: %v", err)
	}

	rows, err := store.LoadInbox("wf")
	if err != nil {
		t.Fatalf("load inbox: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("rows after commit = %d, want exactly the downstream row", len(rows))
	}
	if rows[0].NodeID != "downstream" || rows[0].Payload.GetID() != "downstream-message" {
		t.Fatalf("wrong surviving row: %+v", rows[0])
	}
}

// TestInboxWriteSetRollbackReleasesNoRows proves a definite pre-commit
// rollback leaves neither the downstream row nor the ack delete behind. The
// source row stays claimed because lease acquisition is deliberately outside
// the write-set; the explicit release compensation then reopens it without
// waiting for claim expiry.
func TestInboxWriteSetRollbackReleasesNoRows(t *testing.T) {
	store := neatInboxTestStore(t)
	source := seedWriteSetRow(t, store, "wf", "source", "source-message")
	claimed, err := store.ClaimInboxItem("wf", source.ID, "runner-a", time.Minute)
	if err != nil || !claimed {
		t.Fatalf("claim source: claimed=%v err=%v", claimed, err)
	}

	writeSet, err := store.BeginInboxWriteSet(context.Background())
	if err != nil {
		t.Fatalf("begin write-set: %v", err)
	}
	if err := writeSet.SaveInboxItem(&DurableInboxItem{
		WorkflowID: "wf",
		NodeID:     "downstream",
		Payload:    nodestore.NewMessage().SetID("rolled-back").SetPayload("rolled-back"),
		EnqueuedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("write downstream row before cancellation: %v", err)
	}
	// An unmarshalable downstream payload is a portable write failure: it
	// happens inside the write-set but before that insert can commit, without
	// dialect-specific trigger or constraint plumbing.
	if err := writeSet.SaveInboxItem(&DurableInboxItem{
		WorkflowID: "wf",
		NodeID:     "downstream-2",
		Payload:    nodestore.NewMessage().SetID("never-written").SetPayload(map[string]any{"bad": func() {}}),
		EnqueuedAt: time.Now().UTC(),
	}); err == nil {
		t.Fatal("unmarshalable downstream payload unexpectedly accepted")
	}
	if err := writeSet.Rollback(); err != nil {
		t.Fatalf("rollback write-set: %v", err)
	}

	rows, err := store.LoadInboxFor("wf", "runner-a")
	if err != nil {
		t.Fatalf("load owned rows: %v", err)
	}
	if len(rows) != 1 || rows[0].Sequence != source.Sequence || rows[0].NodeID != "source" {
		t.Fatalf("rollback lost or duplicated the source row: %+v", rows)
	}
	if err := store.ReleaseInboxClaim("wf", source.ID, "runner-a"); err != nil {
		t.Fatalf("release claim compensation: %v", err)
	}
	rows, err = store.LoadInboxFor("wf", "runner-b")
	if err != nil {
		t.Fatalf("load reopened rows: %v", err)
	}
	if len(rows) != 1 || rows[0].Sequence != source.Sequence {
		t.Fatalf("released source row is not immediately claimable by another runner: %+v", rows)
	}
}

// TestInboxWriteSetRejectsWrongOwner proves the confirmation guard prevents a
// runner whose lease was taken over from committing downstream rows under the
// old message. The write-set rolls back and the new owner's row remains.
func TestInboxWriteSetRejectsWrongOwner(t *testing.T) {
	store := neatInboxTestStore(t)
	source := seedWriteSetRow(t, store, "wf", "source", "source-message")
	claimed, err := store.ClaimInboxItem("wf", source.ID, "runner-a", time.Minute)
	if err != nil || !claimed {
		t.Fatalf("claim source: claimed=%v err=%v", claimed, err)
	}
	// Simulate the lease takeover by manually reopening and claiming the row
	// for runner-b before runner-a reaches its short write-set transaction.
	if err := store.ReleaseInboxClaim("wf", source.ID, "runner-a"); err != nil {
		t.Fatalf("release for takeover setup: %v", err)
	}
	claimed, err = store.ClaimInboxItem("wf", source.ID, "runner-b", time.Minute)
	if err != nil || !claimed {
		t.Fatalf("runner-b takeover: claimed=%v err=%v", claimed, err)
	}

	writeSet, err := store.BeginInboxWriteSet(context.Background())
	if err != nil {
		t.Fatalf("begin write-set: %v", err)
	}
	if err := writeSet.SaveInboxItem(&DurableInboxItem{
		WorkflowID: "wf",
		NodeID:     "downstream",
		Payload:    nodestore.NewMessage().SetID("must-roll-back").SetPayload("must-roll-back"),
		EnqueuedAt: time.Now().UTC(),
	}); err != nil {
		t.Fatalf("write downstream row: %v", err)
	}
	confirmed, err := writeSet.ConfirmInboxClaim("wf", source.ID, "runner-a", time.Minute)
	if err == nil && confirmed {
		t.Fatal("stale runner confirmed a claim owned by another runner")
	}
	if err := writeSet.Rollback(); err != nil {
		t.Fatalf("rollback stale write-set: %v", err)
	}
	rows, err := store.LoadInboxFor("wf", "runner-b")
	if err != nil {
		t.Fatalf("load runner-b rows: %v", err)
	}
	if len(rows) != 1 || rows[0].Sequence != source.Sequence || rows[0].NodeID != "source" {
		t.Fatalf("stale write-set altered the inbox: %+v", rows)
	}
}

// TestDurableBackendPipelinesNextClaim proves the engine backend really uses
// the transaction-scoped next-row claim: after CommitWriteSet, the next row
// dequeues without touching the database for a second autocommit claim. The
// database is closed before Dequeue as the detection mechanism — only a
// preclaimed entry can dequeue successfully.
func TestDurableBackendPipelinesNextClaim(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	store, err := NewNeatInboxStore(db)
	if err != nil {
		t.Fatalf("NewNeatInboxStore: %v", err)
	}

	backend := NewDurableInboxBackend("wf", store)
	backend.(interface{ SetDurableNodes(map[string]bool) }).SetDurableNodes(map[string]bool{"source": true, "next": true})
	backend.(claimantSetterForTest).SetClaimant("runner-a", time.Minute)
	controller := backend.(writeSetControllerForTest)

	if err := backend.Enqueue(InboxItem{NodeID: "source", Payload: nodestore.NewMessage().SetID("source")}); err != nil {
		t.Fatalf("enqueue source: %v", err)
	}
	rows, err := store.LoadInbox("wf")
	if err != nil || len(rows) != 1 {
		t.Fatalf("load seeded source: rows=%d err=%v", len(rows), err)
	}
	sourceID := rows[0].ID
	sourceSequence := rows[0].Sequence
	item, ok, err := backend.Dequeue()
	if err != nil || !ok || item.ID != sourceID {
		t.Fatalf("dequeue source: item=%+v ok=%v err=%v", item, ok, err)
	}
	if err := controller.BeginWriteSet(context.Background()); err != nil {
		t.Fatalf("begin write-set: %v", err)
	}
	if err := backend.Enqueue(InboxItem{NodeID: "next", Payload: nodestore.NewMessage().SetID("next")}); err != nil {
		t.Fatalf("enqueue next in write-set: %v", err)
	}
	if err := controller.CommitWriteSet(sourceID, sourceSequence); err != nil {
		t.Fatalf("commit write-set: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close db: %v", err)
	}
	next, ok, err := backend.Dequeue()
	if err != nil {
		t.Fatalf("preclaimed next row required a database claim: %v", err)
	}
	if !ok || next.NodeID != "next" || next.Sequence == 0 {
		t.Fatalf("wrong preclaimed dequeue: item=%+v ok=%v", next, ok)
	}
}

type claimantSetterForTest interface {
	SetClaimant(string, time.Duration)
}

type writeSetControllerForTest interface {
	WriteSetSupported() bool
	BeginWriteSet(context.Context) error
	CommitWriteSet(string, int64) error
	RollbackWriteSet() error
	ReleaseWriteSetClaim(string) error
}
