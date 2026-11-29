package noderunner

import "fmt"

// This file owns the journal DDL: message_instances,
// message_travel_events and message_lineage_edges. Every table follows
// the inbox house identity pattern — a UUIDv7 string `id` primary key
// plus a database-assigned, unique, monotonically increasing
// `sequence` secondary column for ordering. The per-dialect sequence
// mechanism mirrors node_inbox_messages (see inbox_migration.go):
//   - PostgreSQL: `bigserial` — a sequence-owned DEFAULT nextval.
//   - MySQL: `AUTO_INCREMENT` on a non-primary column declared UNIQUE in
//     the same CREATE TABLE (MySQL requires the auto column to be keyed).
//   - SQLite/Turso: plain `integer` populated by an AFTER INSERT trigger
//     from a dedicated AUTOINCREMENT sequence table per journal table.

// journalColumnsDDL renders each table's non-identity column list once so
// the dialect variants cannot drift apart.
func journalColumnsDDL(table string) string {
	switch table {
	case messageInstancesTable:
		return `workflow_id varchar(255) NOT NULL,
			root_id varchar(255) NOT NULL,
			parent_instance_id varchar(255) NULL,
			location_node_id varchar(255) NOT NULL,
			state varchar(255) NOT NULL,
			payload_hash varchar(255) NULL,
			payload_size bigint NULL,
			payload text NULL,
			claim_owner varchar(255) NULL,
			claim_expires_at varchar(255) NULL,
			created_at varchar(32) NULL,
			updated_at varchar(32) NULL`
	case messageTravelEventsTable:
		return `instance_id varchar(255) NOT NULL,
			root_id varchar(255) NULL,
			workflow_id varchar(255) NOT NULL,
			event_type varchar(255) NOT NULL,
			from_node_id varchar(255) NULL,
			to_node_id varchar(255) NULL,
			port varchar(255) NULL,
			runner_id varchar(255) NULL,
			reason text NULL,
			payload_hash varchar(255) NULL,
			payload_size bigint NULL,
			payload text NULL,
			created_at varchar(32) NULL`
	case messageLineageEdgesTable:
		return `parent_instance_id varchar(255) NOT NULL,
			child_instance_id varchar(255) NOT NULL,
			edge_type varchar(255) NOT NULL,
			ordinal bigint NULL,
			workflow_id varchar(255) NOT NULL,
			created_at varchar(32) NULL`
	default:
		return ""
	}
}

// journalIndexesDDL lists the secondary indexes every dialect needs:
// workflow lookups drive the cascade delete, instance lookups drive
// event history reads, and the sweep filters on created_at/updated_at.
func journalIndexesDDL(table string) []string {
	switch table {
	case messageInstancesTable:
		return []string{
			"CREATE INDEX " + table + "_workflow_id_index ON " + table + " (workflow_id)",
			"CREATE INDEX " + table + "_root_id_index ON " + table + " (root_id)",
			"CREATE INDEX " + table + "_updated_at_index ON " + table + " (updated_at)",
		}
	case messageTravelEventsTable:
		return []string{
			"CREATE INDEX " + table + "_instance_id_index ON " + table + " (instance_id)",
			"CREATE INDEX " + table + "_workflow_id_index ON " + table + " (workflow_id)",
			"CREATE INDEX " + table + "_created_at_index ON " + table + " (created_at)",
		}
	case messageLineageEdgesTable:
		return []string{
			"CREATE INDEX " + table + "_parent_index ON " + table + " (parent_instance_id)",
			"CREATE INDEX " + table + "_child_index ON " + table + " (child_instance_id)",
			"CREATE INDEX " + table + "_workflow_id_index ON " + table + " (workflow_id)",
		}
	default:
		return nil
	}
}

// journalCreateStatements renders the CREATE TABLE + index statements
// for one journal table on one dialect.
func journalCreateStatements(driver, table string) ([]string, error) {
	columns := journalColumnsDDL(table)
	if columns == "" {
		return nil, fmt.Errorf("journal migration: unknown table %q", table)
	}
	indexes := journalIndexesDDL(table)
	switch driver {
	case "postgres":
		return append([]string{
			"CREATE TABLE " + table + " (\n" +
				"	id varchar(36) NOT NULL PRIMARY KEY,\n" +
				"	sequence bigserial UNIQUE,\n" +
				"	" + columns + "\n)",
		}, indexes...), nil
	case "mysql":
		// The auto_increment sequence must be declared a key inside the
		// same CREATE TABLE — MySQL rejects an unkeyed auto column.
		return append([]string{
			"CREATE TABLE " + table + " (\n" +
				"	id varchar(36) NOT NULL,\n" +
				"	sequence bigint unsigned NOT NULL AUTO_INCREMENT UNIQUE,\n" +
				"	" + columns + ",\n" +
				"	PRIMARY KEY (id)\n" +
				")",
		}, indexes...), nil
	case "sqlite", "turso":
		statements := []string{
			"CREATE TABLE " + table + " (\n" +
				"	id varchar(36) NOT NULL PRIMARY KEY,\n" +
				"	sequence integer UNIQUE,\n" +
				"	" + columns + "\n)",
		}
		statements = append(statements, indexes...)
		seqTable := table + "_sequence"
		statements = append(statements,
			"CREATE TABLE IF NOT EXISTS "+seqTable+" (v INTEGER PRIMARY KEY AUTOINCREMENT)",
			"CREATE TRIGGER IF NOT EXISTS "+table+"_sequence_trg AFTER INSERT ON "+table+
				" WHEN NEW.sequence IS NULL BEGIN "+
				"INSERT INTO "+seqTable+" (v) VALUES (NULL); "+
				"UPDATE "+table+" SET sequence = last_insert_rowid() WHERE rowid = NEW.rowid; "+
				"END")
		return statements, nil
	default:
		return nil, fmt.Errorf("journal migration: unsupported driver %q", driver)
	}
}

// migrateJournalTables creates the three journal tables when absent
// and renames a legacy `seq` ordering column to `sequence` on tables
// created before the naming amendment. The schema exists regardless of
// the enable flag so turning the journal on needs no migration step;
// writes are gated by the flag.
func (s *NeatInboxStore) migrateJournalTables() error {
	schema := s.db.Schema()
	for _, table := range []string{messageInstancesTable, messageTravelEventsTable, messageLineageEdgesTable} {
		if schema.HasTable(table) {
			if schema.HasColumn(table, "seq") {
				if err := schema.RenameColumn(table, "seq", "sequence"); err != nil {
					return fmt.Errorf("journal migrate %s rename seq to sequence: %w", table, err)
				}
			}
			continue
		}
		statements, err := journalCreateStatements(s.driver, table)
		if err != nil {
			return err
		}
		for _, statement := range statements {
			if _, err := s.sqlDB.Exec(statement); err != nil {
				return fmt.Errorf("create journal table %s on %s: %w", table, s.driver, err)
			}
		}
	}
	return nil
}
