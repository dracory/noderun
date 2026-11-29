package noderunner

import (
	"database/sql"
	"fmt"
	"uuid"
)

// This file owns the node_inbox_messages DDL: the current id/sequence
// shape and the automatic migration from the released seq-primary-key
// shape.
//
// Row identity is the string `id` primary key — a UUIDv7 generated
// client-side by neat's Create before the INSERT. `sequence` is a
// database-assigned, unique, indexed, monotonically increasing secondary
// column used only for FIFO ordering. Gaps are acceptable; reordering is
// not. The per-dialect sequence mechanism:
//   - PostgreSQL: `bigserial` — a sequence-owned DEFAULT nextval.
//   - MySQL: `AUTO_INCREMENT` on a non-primary column declared UNIQUE in
//     the same CREATE TABLE (MySQL requires the auto column to be keyed).
//   - SQLite/Turso: plain `integer` populated by an AFTER INSERT trigger
//     from the dedicated AUTOINCREMENT sequence table
//     node_inbox_messages_sequence — SQLite only auto-assigns an INTEGER
//     PRIMARY KEY, and `id` holds that place here.

// inboxSequenceTable is the SQLite sequence table backing the
// sequence-assigning trigger.
const inboxSequenceTable = "node_inbox_messages_sequence"

// inboxSequenceTrigger assigns the next strictly increasing sequence
// value to rows inserted without an explicit sequence. The NULL insert
// assigns the sequence table's next AUTOINCREMENT rowid (SQLite rejects
// DEFAULT VALUES inside a trigger body); last_insert_rowid() then reads
// that same-connection rowid.
const inboxSequenceTrigger = "node_inbox_messages_sequence_trg"

func isSQLiteDriver(driver string) bool {
	return driver == "sqlite" || driver == "turso"
}

// inboxColumnsDDL renders the shared non-identity column list once so the
// create and the SQLite rebuild cannot drift apart.
func inboxColumnsDDL() string {
	return `workflow_id varchar(255) NOT NULL,
		node_id varchar(255) NOT NULL,
		payload text NOT NULL,
		status varchar(255) NULL,
		claimed_by varchar(255) NULL,
		claimed_at varchar(255) NULL,
		claim_expires_at varchar(255) NULL,
		enqueued_at datetime NULL`
}

// inboxCreateStatements returns the DDL that creates the current
// id/sequence-shaped inbox table (and, on SQLite, its sequence
// support).
func inboxCreateStatements(driver string) ([]string, error) {
	switch driver {
	case "postgres":
		return []string{
			`CREATE TABLE node_inbox_messages (
				id varchar(36) NOT NULL PRIMARY KEY,
				sequence bigserial UNIQUE,
				` + inboxColumnsDDL() + `
			)`,
			`CREATE INDEX node_inbox_messages_workflow_id_index ON node_inbox_messages (workflow_id)`,
		}, nil
	case "mysql":
		// The auto_increment sequence must be declared a key inside the
		// same CREATE TABLE — MySQL rejects an unkeyed auto column, so
		// the UNIQUE attribute cannot wait for a follow-up CREATE INDEX.
		return []string{
			`CREATE TABLE node_inbox_messages (
				id varchar(36) NOT NULL,
				sequence bigint unsigned NOT NULL AUTO_INCREMENT UNIQUE,
				` + inboxColumnsDDL() + `,
				PRIMARY KEY (id),
				INDEX node_inbox_messages_workflow_id_index (workflow_id)
			)`,
		}, nil
	case "sqlite", "turso":
		return append([]string{
			`CREATE TABLE node_inbox_messages (
				id varchar(36) NOT NULL PRIMARY KEY,
				sequence integer UNIQUE,
				` + inboxColumnsDDL() + `
			)`,
			`CREATE INDEX node_inbox_messages_workflow_id_index ON node_inbox_messages (workflow_id)`,
		}, sqliteSequenceSupportStatements()...), nil
	default:
		return nil, fmt.Errorf("inbox store: unsupported driver %q", driver)
	}
}

// sqliteSequenceSupportStatements returns the sequence table and the
// trigger that assigns database-generated sequence values on SQLite.
func sqliteSequenceSupportStatements() []string {
	return []string{
		`CREATE TABLE IF NOT EXISTS ` + inboxSequenceTable + ` (v INTEGER PRIMARY KEY AUTOINCREMENT)`,
		`CREATE TRIGGER IF NOT EXISTS ` + inboxSequenceTrigger + ` AFTER INSERT ON ` + inboxMessagesTable + `
			WHEN NEW.sequence IS NULL
			BEGIN
				INSERT INTO ` + inboxSequenceTable + ` (v) VALUES (NULL);
				UPDATE ` + inboxMessagesTable + ` SET sequence = last_insert_rowid() WHERE rowid = NEW.rowid;
			END`,
	}
}

// createInboxTable creates the current id/sequence-shaped table on an
// empty database.
func (s *NeatInboxStore) createInboxTable() error {
	statements, err := inboxCreateStatements(s.driver)
	if err != nil {
		return err
	}
	for _, statement := range statements {
		if _, err := s.sqlDB.Exec(statement); err != nil {
			return fmt.Errorf("create inbox table on %s: %w", s.driver, err)
		}
	}
	return nil
}

// migrateSeqPrimaryKeyShape upgrades a table created in the released
// shape (auto-increment `seq` primary key, no `id` column) to the
// intermediate id/seq shape. Every row keeps its payload and its ordering
// value; each gains a freshly generated UUIDv7 id. The released `seq`
// column name still exists after this upgrade — migrate() renames it to
// `sequence` next, so this file keeps reading and writing `seq` here as
// the documented legacy-read path.
func (s *NeatInboxStore) migrateSeqPrimaryKeyShape() error {
	switch s.driver {
	case "postgres":
		return s.migrateSeqPKPostgres()
	case "mysql":
		return s.migrateSeqPKMySQL()
	case "sqlite", "turso":
		return s.migrateSeqPKSQLite()
	default:
		return fmt.Errorf("inbox migration: unsupported driver %q", s.driver)
	}
}

// execDDL runs one schema statement and annotates failures with the
// dialect for diagnostics.
func (s *NeatInboxStore) execDDL(statement string) error {
	if _, err := s.sqlDB.Exec(statement); err != nil {
		return fmt.Errorf("inbox migration on %s: %w", s.driver, err)
	}
	return nil
}

// assignInboxRowIDs lists the existing ordering values in order and
// fills each row's id with a new UUIDv7 through the supplied update
// closure.
func (s *NeatInboxStore) assignInboxRowIDs(listSeqs func() ([]int64, error), setID func(seq int64, id string) error) error {
	seqs, err := listSeqs()
	if err != nil {
		return fmt.Errorf("inbox migration list rows: %w", err)
	}
	for _, seq := range seqs {
		if err := setID(seq, uuid.NewV7().String()); err != nil {
			return fmt.Errorf("inbox migration assign id for seq %d: %w", seq, err)
		}
	}
	return nil
}

// migrateSeqPKPostgres upgrades the released shape on PostgreSQL. The
// bigserial seq keeps its sequence-owned default, so after the primary
// key moves to id the column remains database-assigned; migrate() then
// renames it to `sequence`.
func (s *NeatInboxStore) migrateSeqPKPostgres() error {
	if err := s.execDDL(`ALTER TABLE ` + inboxMessagesTable + ` ADD COLUMN id varchar(36)`); err != nil {
		return err
	}
	err := s.assignInboxRowIDs(
		func() ([]int64, error) {
			return s.listInboxSeqs()
		},
		func(seq int64, id string) error {
			_, err := s.sqlDB.Exec(
				`UPDATE `+inboxMessagesTable+` SET id = $1 WHERE seq = $2`, id, seq)
			return err
		},
	)
	if err != nil {
		return err
	}
	for _, statement := range []string{
		`ALTER TABLE ` + inboxMessagesTable + ` ALTER COLUMN id SET NOT NULL`,
		`ALTER TABLE ` + inboxMessagesTable + ` DROP CONSTRAINT node_inbox_messages_pkey`,
		`ALTER TABLE ` + inboxMessagesTable + ` ADD PRIMARY KEY (id)`,
		`CREATE UNIQUE INDEX IF NOT EXISTS node_inbox_messages_sequence_key ON ` + inboxMessagesTable + ` (seq)`,
	} {
		if err := s.execDDL(statement); err != nil {
			return err
		}
	}
	return nil
}

// listInboxSeqs returns every row's seq in seq order.
func (s *NeatInboxStore) listInboxSeqs() ([]int64, error) {
	rows, err := s.sqlDB.Query(`SELECT seq FROM ` + inboxMessagesTable + ` ORDER BY seq`)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var seqs []int64
	for rows.Next() {
		var seq int64
		if err := rows.Scan(&seq); err != nil {
			return nil, err
		}
		seqs = append(seqs, seq)
	}
	return seqs, rows.Err()
}

// migrateSeqPKMySQL upgrades the released shape on MySQL. The unique
// key on seq is added BEFORE the primary key moves: an AUTO_INCREMENT
// column must stay keyed at every step, and one ALTER statement swaps
// the primary key while that unique index already exists; migrate() then
// renames the column to `sequence`.
func (s *NeatInboxStore) migrateSeqPKMySQL() error {
	if err := s.execDDL(`ALTER TABLE ` + inboxMessagesTable + ` ADD COLUMN id varchar(36) NULL`); err != nil {
		return err
	}
	err := s.assignInboxRowIDs(
		func() ([]int64, error) {
			return s.listInboxSeqs()
		},
		func(seq int64, id string) error {
			_, err := s.sqlDB.Exec(
				`UPDATE `+inboxMessagesTable+` SET id = ? WHERE seq = ?`, id, seq)
			return err
		},
	)
	if err != nil {
		return err
	}
	for _, statement := range []string{
		`ALTER TABLE ` + inboxMessagesTable + ` MODIFY COLUMN id varchar(36) NOT NULL`,
		`ALTER TABLE ` + inboxMessagesTable + ` ADD UNIQUE KEY node_inbox_messages_sequence_key (seq)`,
		`ALTER TABLE ` + inboxMessagesTable + ` DROP PRIMARY KEY, ADD PRIMARY KEY (id)`,
	} {
		if err := s.execDDL(statement); err != nil {
			return err
		}
	}
	return nil
}

// migrateSeqPKSQLite upgrades the released shape on SQLite by
// rebuilding the table: SQLite cannot drop or replace a column-level
// INTEGER PRIMARY KEY, so the rows are copied into a new id/sequence
// table inside one transaction, then the table is renamed into place —
// the rebuild IS the seq->sequence rename on this dialect. Ordering
// values are preserved; the sequence table is seeded past the maximum so
// assigned values continue strictly increasing.
func (s *NeatInboxStore) migrateSeqPKSQLite() error {
	tx, err := s.sqlDB.Begin()
	if err != nil {
		return fmt.Errorf("inbox migration begin: %w", err)
	}
	commit := false
	defer func() {
		if !commit {
			_ = tx.Rollback()
		}
	}()

	if _, err := tx.Exec(`CREATE TABLE node_inbox_messages_new (
		id varchar(36) NOT NULL PRIMARY KEY,
		sequence integer UNIQUE,
		` + inboxColumnsDDL() + `
	)`); err != nil {
		return fmt.Errorf("inbox migration create new table: %w", err)
	}

	rows, err := tx.Query(`SELECT seq, workflow_id, node_id, payload, status, claimed_by, claimed_at, claim_expires_at, enqueued_at FROM ` + inboxMessagesTable + ` ORDER BY seq`)
	if err != nil {
		return fmt.Errorf("inbox migration read released rows: %w", err)
	}
	type releasedRow struct {
		seq                                          int64
		workflowID, nodeID, payload                  string
		status, claimedBy, claimedAt, claimExpiresAt sql.NullString
		enqueuedAt                                   sql.NullTime
	}
	var pending []releasedRow
	for rows.Next() {
		var r releasedRow
		if err := rows.Scan(&r.seq, &r.workflowID, &r.nodeID, &r.payload, &r.status, &r.claimedBy, &r.claimedAt, &r.claimExpiresAt, &r.enqueuedAt); err != nil {
			_ = rows.Close()
			return fmt.Errorf("inbox migration scan released row: %w", err)
		}
		pending = append(pending, r)
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("inbox migration iterate released rows: %w", err)
	}
	if err := rows.Close(); err != nil {
		return fmt.Errorf("inbox migration close released rows: %w", err)
	}

	insert := `INSERT INTO node_inbox_messages_new (id, sequence, workflow_id, node_id, payload, status, claimed_by, claimed_at, claim_expires_at, enqueued_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	var maxSeq int64
	for _, r := range pending {
		if _, err := tx.Exec(insert, uuid.NewV7().String(), r.seq, r.workflowID, r.nodeID, r.payload, r.status, r.claimedBy, r.claimedAt, r.claimExpiresAt, r.enqueuedAt); err != nil {
			return fmt.Errorf("inbox migration copy row seq %d: %w", r.seq, err)
		}
		if r.seq > maxSeq {
			maxSeq = r.seq
		}
	}

	for _, statement := range []string{
		`DROP TABLE ` + inboxMessagesTable,
		`ALTER TABLE node_inbox_messages_new RENAME TO ` + inboxMessagesTable,
		`CREATE INDEX node_inbox_messages_workflow_id_index ON ` + inboxMessagesTable + ` (workflow_id)`,
	} {
		if _, err := tx.Exec(statement); err != nil {
			return fmt.Errorf("inbox migration swap table: %w", err)
		}
	}
	for _, statement := range sqliteSequenceSupportStatements() {
		if _, err := tx.Exec(statement); err != nil {
			return fmt.Errorf("inbox migration sequence support: %w", err)
		}
	}
	if maxSeq > 0 {
		if _, err := tx.Exec(`INSERT INTO `+inboxSequenceTable+` (v) VALUES (?)`, maxSeq); err != nil {
			return fmt.Errorf("inbox migration seed sequence: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("inbox migration commit: %w", err)
	}
	commit = true
	return nil
}
