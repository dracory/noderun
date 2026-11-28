package noderunner

import (
	"database/sql"
	"fmt"
	"time"

	"github.com/dracory/neat"
	neatschema "github.com/dracory/neat/contracts/database/schema"
)

// neat_leases.go ports flowadmin/storage/neat_leases.go onto the new
// stack: a neat-backed LeaseStore sharing the nodestore entity DB
// (constructed on the same *sql.DB as the NeatInboxStore — see
// nodeadmin wiring). Leases decide which runner drains a workflow's
// durable inbox and executes its graph when several runners share one
// database.
//
// Expiry is stored as UTC 'YYYY-MM-DD HH:MM:SS' text. Expiry decisions are
// made in Go against the database clock probed through the driver rather than
// through SQL datetime arithmetic because the column is text and
// CURRENT_TIMESTAMP representations/types differ across SQLite, PostgreSQL and
// MySQL. Claim updates use portable compare-and-swap equality predicates over
// the exact lease state read before the update.
//
// Table names are distinct from flowadmin's (node_workflow_leases /
// node_runners) so the two engines never fight over the same lease
// rows while the cutover runs both stacks side by side.

const (
	leaseTableName  = "node_workflow_leases"
	runnerTableName = "node_runners"
)

// runnerRow is the database row for the node_runners table
type runnerRow struct {
	RunnerID     string `db:"runner_id"`
	Hostname     string `db:"hostname"`
	Version      string `db:"version"`
	LastSeen     string `db:"last_seen"`
	RunningCount int64  `db:"running_count"`
}

// TableName specifies the table name
func (runnerRow) TableName() string {
	return runnerTableName
}

// leaseRow is the database row for the node_workflow_leases table.
// ExpiresAt is stored as UTC 'YYYY-MM-DD HH:MM:SS' text so the value passes
// through every supported SQL dialect unchanged; expiry ordering is evaluated
// in Go against the probed database clock.
type leaseRow struct {
	WorkflowID string `db:"workflow_id"`
	RunnerID   string `db:"runner_id"`
	ExpiresAt  string `db:"expires_at"`
	Generation int64  `db:"generation"`
}

// TableName specifies the table name
func (leaseRow) TableName() string {
	return leaseTableName
}

// leaseExpiryAt converts the probed database time plus a TTL into the stored
// expiry timestamp. Using the database clock for both the comparison and the
// written expiry keeps hosts with skewed local clocks in agreement.
func leaseExpiryAt(now time.Time, ttl time.Duration) string {
	return formatPortableSQLTime(now.Add(ttl))
}

// parseLeaseTime reads a stored lease timestamp.
func parseLeaseTime(s string) time.Time {
	if parsed, ok := parsePortableSQLTime(s); ok {
		return parsed
	}
	return time.Time{}
}

// NeatLeaseStore is the neat-backed LeaseStore for the new stack.
// Construct it on the same *sql.DB the entitystore uses (see
// nodeadmin) so leases coordinate every runner on that database.
type NeatLeaseStore struct {
	db         *neat.Database
	sqlDB      *sql.DB
	driver     string
	clockProbe databaseClockProbe
}

// NewNeatLeaseStore wraps an open *sql.DB in a neat Database (driver
// auto-detected) and migrates the lease/runner tables. The caller
// keeps ownership of sqlDB — Close only releases neat's bookkeeping.
func NewNeatLeaseStore(sqlDB *sql.DB) (*NeatLeaseStore, error) {
	if sqlDB == nil {
		return nil, fmt.Errorf("neat lease store: sqlDB is nil")
	}
	db, err := neat.NewFromSQLDB(sqlDB)
	if err != nil {
		return nil, fmt.Errorf("neat lease store: %w", err)
	}
	s := &NeatLeaseStore{
		db:     db,
		sqlDB:  sqlDB,
		driver: db.Query().Driver().String(),
	}
	if err := s.migrate(); err != nil {
		return nil, fmt.Errorf("neat lease store migrate: %w", err)
	}
	return s, nil
}

// migrate creates node_workflow_leases and node_runners on first use.
func (s *NeatLeaseStore) migrate() error {
	schema := s.db.Schema()
	if !schema.HasTable(runnerTableName) {
		err := schema.Create(runnerTableName, func(t neatschema.Blueprint) {
			t.String("runner_id")
			t.String("hostname").Nullable()
			t.String("version").Nullable()
			t.String("last_seen").Nullable()
			t.Integer("running_count").Nullable()
			t.Primary("runner_id")
		})
		if err != nil {
			return err
		}
	}
	if !schema.HasTable(leaseTableName) {
		err := schema.Create(leaseTableName, func(t neatschema.Blueprint) {
			t.String("workflow_id")
			t.String("runner_id")
			// String-typed (not DateTime) so the 'YYYY-MM-DD HH:MM:SS'
			// UTC value passes through verbatim. Expiry comparisons are
			// performed in Go rather than as SQL datetime arithmetic —
			// the same pattern as the inbox claim columns.
			t.String("expires_at")
			t.Integer("generation")
			t.Primary("workflow_id")
		})
		if err != nil {
			return err
		}
	}
	return nil
}

// ClaimLease implements LeaseStore. It probes the database clock once per
// claim batch, evaluates expiry in Go against that value after reading the
// row, and transfers ownership with one atomic compare-and-swap UPDATE
// constrained to the exact runner/expiry state that was read. When no row
// exists, the natural-key insert itself is the first ownership race: only one
// concurrent insert can win the workflow primary key.
func (s *NeatLeaseStore) ClaimLease(workflowID, runnerID string, ttl time.Duration) (bool, string, error) {
	if workflowID == "" || runnerID == "" {
		return false, "", fmt.Errorf("workflowID and runnerID are required")
	}
	now, err := readDatabaseClock(s.sqlDB, s.clockProbe)
	if err != nil {
		return false, "", fmt.Errorf("failed to read database clock for lease claim: %w", err)
	}

	var insertErr error
	for attempt := 0; attempt < 4; attempt++ {
		expiry := leaseExpiryAt(now, ttl)

		var row leaseRow
		err := s.db.Query().Model(&leaseRow{}).Where("workflow_id = ?", workflowID).First(&row)
		if err == nil {
			if row.RunnerID != runnerID && !portableSQLTimeExpired(row.ExpiresAt, now) {
				return false, row.RunnerID, nil
			}

			res, updateErr := s.db.Query().Table(leaseTableName).
				Where("workflow_id = ? AND runner_id = ? AND expires_at = ?", workflowID, row.RunnerID, row.ExpiresAt).
				// generation is left untouched — the neat Update builder
				// cannot express "generation + 1" and the counter is
				// advisory anyway (lease decisions ride on expiry).
				Update(map[string]interface{}{
					"runner_id":  runnerID,
					"expires_at": expiry,
				})
			if updateErr != nil {
				return false, "", fmt.Errorf("failed to claim lease: %w", updateErr)
			}
			if res.RowsAffected > 0 {
				return true, "", nil
			}
			// Another runner changed or removed the row between the read and
			// the compare-and-swap update. Re-read and let the next attempt
			// decide whether this runner may insert or claim it.
			time.Sleep(time.Duration(attempt+1) * time.Millisecond)
			continue
		}
		if !isNeatNotFound(err) {
			return false, "", fmt.Errorf("failed to read lease: %w", err)
		}

		// These tables use natural primary keys and have no id column, so the
		// insert deliberately does not use neat's auto-increment-oriented
		// InsertGetId.
		insertErr = neatSQLInsert(
			s.sqlDB,
			s.driver,
			leaseTableName,
			[]string{"workflow_id", "runner_id", "expires_at", "generation"},
			[]any{workflowID, runnerID, expiry, 1},
		)
		if insertErr == nil {
			return true, "", nil
		}
		// Usually this is a duplicate-key race with another claimant. Looping
		// re-reads the winner's row; a real database error is returned below
		// if no row appears. The short backoff also gives SQLite's writer lock
		// time to clear before the retry.
		time.Sleep(time.Duration(attempt+1) * time.Millisecond)
	}

	var row leaseRow
	if err := s.db.Query().Model(&leaseRow{}).Where("workflow_id = ?", workflowID).First(&row); err == nil {
		if row.RunnerID == runnerID {
			return true, "", nil
		}
		return false, row.RunnerID, nil
	}
	if insertErr != nil {
		return false, "", fmt.Errorf("failed to insert lease: %w", insertErr)
	}
	return false, "", fmt.Errorf("failed to claim lease after concurrent retries")
}

// RenewLease implements LeaseStore. Zero rows affected means the lease
// was lost (taken over or released).
func (s *NeatLeaseStore) RenewLease(workflowID, runnerID string, ttl time.Duration) (bool, error) {
	now, err := readDatabaseClock(s.sqlDB, s.clockProbe)
	if err != nil {
		return false, fmt.Errorf("failed to read database clock for lease renewal: %w", err)
	}
	res, err := s.db.Query().Table(leaseTableName).
		Where("workflow_id = ? AND runner_id = ?", workflowID, runnerID).
		Update(map[string]interface{}{"expires_at": leaseExpiryAt(now, ttl)})
	if err != nil {
		return false, fmt.Errorf("failed to renew lease: %w", err)
	}
	if res.RowsAffected > 0 {
		return true, nil
	}
	// MySQL reports zero affected rows when a renewal within the stored
	// one-second resolution writes the same expiry value. Confirm ownership
	// instead of treating that no-op write as a lost lease.
	var row leaseRow
	err = s.db.Query().Model(&leaseRow{}).
		Where("workflow_id = ? AND runner_id = ?", workflowID, runnerID).
		First(&row)
	if err == nil {
		return true, nil
	}
	if isNeatNotFound(err) {
		return false, nil
	}
	return false, fmt.Errorf("failed to confirm renewed lease: %w", err)
}

// ReleaseLease implements LeaseStore.
func (s *NeatLeaseStore) ReleaseLease(workflowID, runnerID string) error {
	if _, err := s.db.Query().Model(&leaseRow{}).
		Where("workflow_id = ?", workflowID).
		Where("runner_id = ?", runnerID).
		Delete(); err != nil {
		return fmt.Errorf("failed to release lease: %w", err)
	}
	return nil
}

// ListLeases implements LeaseStore.
func (s *NeatLeaseStore) ListLeases() ([]Lease, error) {
	var rows []leaseRow
	if err := s.db.Query().Model(&leaseRow{}).Find(&rows); err != nil {
		return nil, fmt.Errorf("failed to list leases: %w", err)
	}
	leases := make([]Lease, 0, len(rows))
	for _, r := range rows {
		leases = append(leases, Lease{
			WorkflowID: r.WorkflowID,
			RunnerID:   r.RunnerID,
			ExpiresAt:  parseLeaseTime(r.ExpiresAt),
			Generation: r.Generation,
		})
	}
	return leases, nil
}

// UpsertRunner implements LeaseStore.
func (s *NeatLeaseStore) UpsertRunner(r Runner) error {
	if r.RunnerID == "" {
		return fmt.Errorf("runner ID is required")
	}
	now := formatPortableSQLTime(time.Now().UTC())
	res, err := s.db.Query().Table(runnerTableName).
		Where("runner_id = ?", r.RunnerID).
		Update(map[string]interface{}{
			"hostname":      r.Hostname,
			"version":       r.Version,
			"last_seen":     now,
			"running_count": r.RunningCount,
		})
	if err != nil {
		return fmt.Errorf("failed to upsert runner: %w", err)
	}
	if res.RowsAffected > 0 {
		return nil
	}
	// MySQL reports zero affected rows when the heartbeat writes the same
	// values within the stored one-second resolution. If the natural-key row
	// is already present, the upsert has nothing left to do; do not fall
	// through to a duplicate-key insert.
	var existing runnerRow
	lookupErr := s.db.Query().Model(&runnerRow{}).Where("runner_id = ?", r.RunnerID).First(&existing)
	if lookupErr == nil {
		return nil
	}
	if !isNeatNotFound(lookupErr) {
		return fmt.Errorf("failed to confirm runner upsert: %w", lookupErr)
	}
	err = neatSQLInsert(
		s.sqlDB,
		s.driver,
		runnerTableName,
		[]string{"runner_id", "hostname", "version", "last_seen", "running_count"},
		[]any{r.RunnerID, r.Hostname, r.Version, now, r.RunningCount},
	)
	if err != nil {
		return fmt.Errorf("failed to insert runner: %w", err)
	}
	return nil
}

// ListRunners implements LeaseStore.
func (s *NeatLeaseStore) ListRunners() ([]Runner, error) {
	var rows []runnerRow
	if err := s.db.Query().Model(&runnerRow{}).Find(&rows); err != nil {
		return nil, fmt.Errorf("failed to list runners: %w", err)
	}
	runners := make([]Runner, 0, len(rows))
	for _, r := range rows {
		runners = append(runners, Runner{
			RunnerID:     r.RunnerID,
			Hostname:     r.Hostname,
			Version:      r.Version,
			LastSeen:     parseLeaseTime(r.LastSeen),
			RunningCount: int(r.RunningCount),
		})
	}
	return runners, nil
}

// Compile-time check that NeatLeaseStore satisfies the engine contract.
var _ LeaseStore = (*NeatLeaseStore)(nil)
