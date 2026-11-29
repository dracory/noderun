//go:build integration

package integrationtests

import (
	"database/sql"
	"fmt"
	"testing"
	"time"

	noderunner "github.com/dracory/noderun"
	"github.com/dracory/nodestore"
)

// releasedShapeDDL returns the CREATE TABLE for the released
// node_inbox_messages shape: `seq` as the auto-increment primary key,
// no `id` column. These fixtures prove the store constructor migrates a
// released database — UUIDv7 ids are assigned, `seq` is renamed to
// `sequence`, and every ordering value survives.
func releasedShapeDDL(dialect string) (string, error) {
	columns := "\n" +
		"\t\tworkflow_id varchar(255) NOT NULL,\n" +
		"\t\tnode_id varchar(255) NOT NULL,\n" +
		"\t\tpayload text NOT NULL,\n" +
		"\t\tstatus varchar(255) NULL,\n" +
		"\t\tclaimed_by varchar(255) NULL,\n" +
		"\t\tclaimed_at varchar(255) NULL,\n" +
		"\t\tclaim_expires_at varchar(255) NULL,\n" +
		"\t\tenqueued_at "
	switch dialect {
	case "postgres":
		return "CREATE TABLE node_inbox_messages (\n\t\tseq bigserial PRIMARY KEY,\n" + columns + "timestamp NULL\n\t)", nil
	case "mysql":
		return "CREATE TABLE node_inbox_messages (\n\t\tseq bigint unsigned NOT NULL AUTO_INCREMENT PRIMARY KEY,\n" + columns + "datetime NULL\n\t)", nil
	case "sqlite":
		return "CREATE TABLE node_inbox_messages (\n\t\tseq INTEGER PRIMARY KEY AUTOINCREMENT,\n\t\tworkflow_id TEXT NOT NULL,\n\t\tnode_id TEXT NOT NULL,\n\t\tpayload TEXT NOT NULL,\n\t\tstatus TEXT,\n\t\tclaimed_by TEXT,\n\t\tclaimed_at TEXT,\n\t\tclaim_expires_at TEXT,\n\t\tenqueued_at DATETIME\n\t)", nil
	default:
		return "", fmt.Errorf("unknown dialect %q", dialect)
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

			if _, err := sqlDB.Exec("DROP TABLE IF EXISTS node_inbox_messages"); err != nil {
				t.Fatalf("%s: drop table: %v", kind, err)
			}
			ddl, err := releasedShapeDDL(dialect)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := sqlDB.Exec(ddl); err != nil {
				t.Fatalf("%s: create released-shape table: %v", kind, err)
			}
			insert := "INSERT INTO node_inbox_messages (workflow_id, node_id, payload, enqueued_at) VALUES " +
				"('released-wf', 'node-a', '{\"id\":\"pre-1\",\"payload\":\"first\"}', '2026-01-01 00:00:00')," +
				"('released-wf', 'node-b', '{\"id\":\"pre-2\",\"payload\":\"second\"}', '2026-01-01 00:00:01')"
			if _, err := sqlDB.Exec(insert); err != nil {
				t.Fatalf("%s: seed released-shape rows: %v", kind, err)
			}

			store, err := noderunner.NewNeatInboxStore(sqlDB)
			if err != nil {
				t.Fatalf("%s: adopt released-shape table: %v", kind, err)
			}
			t.Cleanup(func() { _ = store.DeleteWorkflowInbox("released-wf") })

			// The rename migration ran: `seq` must be gone, `sequence`
			// must carry the preserved 1,2 ordering values.
			if columnExists(t, sqlDB, dialect, "node_inbox_messages", "seq") {
				t.Fatalf("%s: legacy seq column still present after migration", kind)
			}
			if !columnExists(t, sqlDB, dialect, "node_inbox_messages", "sequence") {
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

// columnExists reports whether the table carries the named column, via
// the dialect's catalog.
func columnExists(t *testing.T, db *sql.DB, dialect, table, column string) bool {
	t.Helper()
	var query string
	switch dialect {
	case "postgres":
		query = "SELECT COUNT(*) FROM information_schema.columns WHERE table_name =  AND column_name = "
	case "mysql":
		query = "SELECT COUNT(*) FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = ? AND column_name = ?"
	default:
		rows, err := db.Query("SELECT name FROM pragma_table_info(" + table + ")")
		if err != nil {
			t.Fatalf("pragma_table_info %s: %v", table, err)
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var name string
			if err := rows.Scan(&name); err != nil {
				t.Fatalf("scan pragma row: %v", err)
			}
			if name == column {
				return true
			}
		}
		return false
	}
	var count int
	if err := db.QueryRow(query, table, column).Scan(&count); err != nil {
		t.Fatalf("column lookup %s.%s on %s: %v", table, column, dialect, err)
	}
	return count > 0
}
