//go:build integration

package integrationtests

import (
	"errors"
	"testing"
	"time"

	"github.com/dracory/neat"
	contractsdb "github.com/dracory/neat/contracts/database"
	contractsschema "github.com/dracory/neat/contracts/database/schema"
	neatdb "github.com/dracory/neat/database"
	noderunner "github.com/dracory/noderun"
	"github.com/dracory/nodestore"
)

// releasedInboxRow models the released node_inbox_messages shape — an
// auto-increment `seq` primary key and no `id` column — so both schema
// creation and seeding go through neat, never raw SQL.
type releasedInboxRow struct {
	Seq            int64  `db:"seq"`
	WorkflowID     string `db:"workflow_id"`
	NodeID         string `db:"node_id"`
	Payload        string `db:"payload"`
	Status         string `db:"status"`
	ClaimedBy      string `db:"claimed_by"`
	ClaimedAt      string `db:"claimed_at"`
	ClaimExpiresAt string `db:"claim_expires_at"`
	EnqueuedAt     string `db:"enqueued_at"`
}

// TableName pins the released table name.
func (releasedInboxRow) TableName() string { return "node_inbox_messages" }

// releasedShapeSetup drops any stale inbox table, recreates the released
// seq-primary-key shape via neat's schema builder, and seeds the two
// fixture rows through neat.
func releasedShapeSetup(t *testing.T, ndb *neatdb.Database, dialect string) {
	t.Helper()
	if err := ndb.Schema().DropIfExists("node_inbox_messages"); err != nil {
		t.Fatalf("drop stale inbox table: %v", err)
	}
	err := ndb.Schema().Create("node_inbox_messages", func(tb contractsschema.Blueprint) {
		tb.ID("seq")
		tb.String("workflow_id")
		tb.String("node_id")
		tb.Text("payload")
		tb.String("status").Nullable()
		tb.String("claimed_by").Nullable()
		tb.String("claimed_at").Nullable()
		tb.String("claim_expires_at").Nullable()
		tb.DateTime("enqueued_at").Nullable()
	})
	if err != nil {
		t.Fatalf("create released-shape table: %v", err)
	}
	for _, row := range []releasedInboxRow{
		{WorkflowID: "released-wf", NodeID: "node-a", Payload: `{"id":"pre-1","payload":"first"}`, EnqueuedAt: "2026-01-01 00:00:00"},
		{WorkflowID: "released-wf", NodeID: "node-b", Payload: `{"id":"pre-2","payload":"second"}`, EnqueuedAt: "2026-01-01 00:00:01"},
	} {
		if dialect == "postgres" {
			// EXCEPTION (neat capability gap, pending GOD/sweep ruling):
			// neat's Create always emits RETURNING id on PostgreSQL, so a
			// row cannot be inserted into a table without an `id` column.
			// The released shape has none by definition, so this seed goes
			// through the raw handle neat exposes via Database.DB().
			rawDB, err := ndb.DB()
			if err != nil {
				t.Fatalf("acquire raw handle for pg seed: %v", err)
			}
			if _, err := rawDB.Exec(
				`INSERT INTO node_inbox_messages (workflow_id, node_id, payload, enqueued_at) VALUES ($1, $2, $3, $4)`,
				row.WorkflowID, row.NodeID, row.Payload, row.EnqueuedAt); err != nil {
				t.Fatalf("seed released-shape row (pg exception): %v", err)
			}
			continue
		}
		if err := ndb.Query().Model(&releasedInboxRow{}).Omit("seq").Create(&row); err != nil {
			t.Fatalf("seed released-shape row: %v (unwrap: %v)", err, errors.Unwrap(err))
		}
	}
}

// TestReleasedShapeMigration builds node_inbox_messages in the released
// (seq-primary-key) shape on every dialect, seeds rows, then lets
// NewNeatInboxStore migrate it: ids must be assigned, seq must become
// `sequence` with values preserved, and the store must keep working.
func TestReleasedShapeMigration(t *testing.T) {
	for _, kind := range []string{"sqlite", "postgres", "mysql"} {
		kind := kind
		t.Run(kind, func(t *testing.T) {
			sqlDB, dialect := openRawTestDatabase(t, kind)
			defer func() { _ = sqlDB.Close() }()

			ndb, err := neat.NewFromSQLDB(sqlDB, neatdb.WithDriver(contractsdb.Driver(dialect)))
			if err != nil {
				t.Fatalf("%s: wrap sql.DB in neat: %v", kind, err)
			}
			releasedShapeSetup(t, ndb, dialect)

			store, err := noderunner.NewNeatInboxStore(sqlDB)
			if err != nil {
				t.Fatalf("%s: adopt released-shape table: %v", kind, err)
			}
			t.Cleanup(func() { _ = store.DeleteWorkflowInbox("released-wf") })

			// The rename migration ran: `seq` must be gone, `sequence`
			// must carry the preserved 1,2 ordering values.
			if columnExists(t, ndb, "node_inbox_messages", "seq") {
				t.Fatalf("%s: legacy seq column still present after migration", kind)
			}
			if !columnExists(t, ndb, "node_inbox_messages", "sequence") {
				t.Fatalf("%s: sequence column missing after migration", kind)
			}

			migrated, err := store.LoadInbox("released-wf")
			if err != nil || len(migrated) != 2 {
				t.Fatalf("%s: migrated load: rows=%d err=%v", kind, len(migrated), err)
			}
			for i, want := range []int64{1, 2} {
				if migrated[i].Sequence != want {
					t.Fatalf("%s: migrated row %d sequence = %d, want %d", kind, i, migrated[i].Sequence, want)
				}
				if migrated[i].ID == "" {
					t.Fatalf("%s: migrated row %d has no assigned id", kind, i)
				}
			}
			if migrated[0].Payload.GetPayload() != "first" || migrated[1].Payload.GetPayload() != "second" {
				t.Fatalf("%s: migrated payloads corrupted: %v / %v",
					kind, migrated[0].Payload.GetPayload(), migrated[1].Payload.GetPayload())
			}

			// Post-migration writes keep assigning increasing sequences.
			item := &noderunner.DurableInboxItem{
				WorkflowID: "released-wf",
				NodeID:     "node-c",
				Payload:    nodestore.NewMessage().SetID("post-msg").SetPayload("third"),
			}
			if err := store.SaveInboxItem(item); err != nil {
				t.Fatalf("%s: save post-migration row: %v", kind, err)
			}
			if item.Sequence <= 2 {
				t.Fatalf("%s: post-migration sequence = %d, want > 2", kind, item.Sequence)
			}
			claimed, err := store.ClaimInboxItem("released-wf", item.ID, "runner-released", time.Minute)
			if err != nil || !claimed {
				t.Fatalf("%s: claim post-migration row: claimed=%v err=%v", kind, claimed, err)
			}
		})
	}
}

// columnExists reports whether the table carries the named column via
// neat's schema API — no raw catalog queries.
func columnExists(t *testing.T, ndb *neatdb.Database, table, column string) bool {
	t.Helper()
	return ndb.Schema().HasColumn(table, column)
}
