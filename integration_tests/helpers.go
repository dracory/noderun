//go:build integration

package integrationtests

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	noderunner "github.com/dracory/noderun"
	"github.com/dracory/nodestore"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/lib/pq"
	_ "modernc.org/sqlite"
)

type testDatabase struct {
	name     string
	dialect  string
	sqlDB    *sql.DB
	store    *nodestore.EntityInboxStore
	workflow string
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

// testDatabaseDSN resolves the driver, DSN and noderun dialect for one
// test database kind. Environment variables override the defaults.
func testDatabaseDSN(t *testing.T, kind string) (driver, dsn, dialect string) {
	switch kind {
	case "mysql":
		host := envOr("MYSQL_HOST", "127.0.0.1")
		port := envOr("MYSQL_PORT", "3306")
		database := envOr("MYSQL_DATABASE", "test")
		user := envOr("MYSQL_USER", "root")
		password := envOr("MYSQL_PASS", "root")
		driver = "mysql"
		dialect = "mysql"
		dsn = fmt.Sprintf("%s:%s@tcp(%s:%s)/%s?charset=utf8mb4&parseTime=true&loc=UTC", user, password, host, port, database)
	case "postgres":
		host := envOr("POSTGRES_HOST", "127.0.0.1")
		port := envOr("POSTGRES_PORT", "55432")
		database := envOr("POSTGRES_DATABASE", "test")
		user := envOr("POSTGRES_USER", "test")
		password := envOr("POSTGRES_PASS", "test")
		sslmode := envOr("POSTGRES_SSLMODE", "disable")
		driver = "postgres"
		dialect = "postgres"
		dsn = fmt.Sprintf("postgres://%s:%s@%s:%s/%s?sslmode=%s", user, password, host, port, database, sslmode)
	case "sqlite":
		path := filepath.Join(t.TempDir(), "inbox-integration.db")
		driver = "sqlite"
		dialect = "sqlite"
		dsn = "file:" + filepath.ToSlash(path) + "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)"
	default:
		return "", "", ""
	}
	return driver, dsn, dialect
}

// openRawTestDatabase opens a test database without constructing an
// inbox store, for tests that must control the schema first.
func openRawTestDatabase(t *testing.T, kind string) (*sql.DB, string) {
	t.Helper()
	driver, dsn, dialect := testDatabaseDSN(t, kind)
	if driver == "" {
		t.Fatalf("unknown database kind %q", kind)
	}
	sqlDB, err := sql.Open(driver, dsn)
	if err != nil {
		t.Fatalf("open %s database: %v", kind, err)
	}
	sqlDB.SetMaxOpenConns(8)
	sqlDB.SetMaxIdleConns(4)

	waitForPing(t, sqlDB, kind)
	return sqlDB, dialect
}

func openTestDatabase(t *testing.T, kind string) *testDatabase {
	t.Helper()

	sqlDB, dialect := openRawTestDatabase(t, kind)

	store, err := nodestore.NewEntityInboxStoreFromDB(sqlDB)
	if err != nil {
		_ = sqlDB.Close()
		t.Fatalf("create inbox store on %s: %v", kind, err)
	}

	workflow := fmt.Sprintf("integration-%s-%d", kind, time.Now().UnixNano())
	target := &testDatabase{
		name:     kind,
		dialect:  dialect,
		sqlDB:    sqlDB,
		store:    store,
		workflow: workflow,
	}
	t.Cleanup(func() {
		_ = store.DeleteWorkflowInbox(workflow)
		_ = sqlDB.Close()
	})
	return target
}

func waitForPing(t *testing.T, db *sql.DB, kind string) {
	t.Helper()
	if kind == "sqlite" {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := db.PingContext(ctx); err != nil {
			t.Fatalf("ping sqlite: %v", err)
		}
		return
	}

	deadline := time.Now().Add(90 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		lastErr = db.PingContext(ctx)
		cancel()
		if lastErr == nil {
			return
		}
		time.Sleep(time.Second)
	}
	t.Fatalf("database %s did not become ready within 90s: %v", kind, lastErr)
}

func seedInboxMessages(t *testing.T, target *testDatabase, total int, nodeIDs []string, prefix string) []string {
	t.Helper()
	ids := make([]string, 0, total)
	for i := 0; i < total; i++ {
		id := fmt.Sprintf("%s-%04d", prefix, i)
		ids = append(ids, id)
		item := &noderunner.DurableInboxItem{
			WorkflowID: target.workflow,
			NodeID:     nodeIDs[i%len(nodeIDs)],
			Payload: nodestore.NewMessage().
				SetID(id).
				SetPayload(fmt.Sprintf("payload-%04d", i)).
				SetMetadata(map[string]interface{}{"ordinal": i}),
			EnqueuedAt: time.Now().UTC(),
		}
		if err := target.store.SaveInboxItem(item); err != nil {
			t.Fatalf("seed message %s: %v", id, err)
		}
		if item.Sequence <= 0 {
			t.Fatalf("seed message %s did not receive a positive sequence", id)
		}
	}
	return ids
}

type processingWindow struct {
	token     int64
	messageID string
	sequence  int64
	runnerID  string
	start     time.Time
	end       time.Time
	completed bool
	acked     bool
}

type processingLog struct {
	mu          sync.Mutex
	nextToken   int64
	started     int64
	byToken     map[int64]*processingWindow
	byMessageID map[string][]*processingWindow
}

func newProcessingLog() *processingLog {
	return &processingLog{
		byToken:     map[int64]*processingWindow{},
		byMessageID: map[string][]*processingWindow{},
	}
}

func (l *processingLog) start(messageID string, sequence int64, runnerID string) (int64, int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.nextToken++
	l.started++
	window := &processingWindow{
		token:     l.nextToken,
		messageID: messageID,
		sequence:  sequence,
		runnerID:  runnerID,
		start:     time.Now(),
	}
	l.byToken[window.token] = window
	l.byMessageID[messageID] = append(l.byMessageID[messageID], window)
	return window.token, l.started
}

func (l *processingLog) finish(token int64, completed bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if window, ok := l.byToken[token]; ok {
		window.end = time.Now()
		window.completed = completed
	}
}

func (l *processingLog) ack(token int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if window, ok := l.byToken[token]; ok {
		window.acked = true
	}
}

func (l *processingLog) uniqueAckedCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	count := 0
	for _, windows := range l.byMessageID {
		for _, window := range windows {
			if window.acked {
				count++
				break
			}
		}
	}
	return count
}

type logSummary struct {
	startedDeliveries   int
	completedDeliveries int
	ackedDeliveries     int
	uniqueCompleted     int
	uniqueAcked         int
	duplicates          int
}

func (l *processingLog) summary() logSummary {
	l.mu.Lock()
	defer l.mu.Unlock()
	summary := logSummary{startedDeliveries: int(l.started)}
	for _, windows := range l.byMessageID {
		completedForMessage := 0
		messageCompleted := false
		messageAcked := false
		for _, window := range windows {
			if window.completed {
				summary.completedDeliveries++
				completedForMessage++
				messageCompleted = true
			}
			if window.acked {
				summary.ackedDeliveries++
				messageAcked = true
			}
		}
		if messageCompleted {
			summary.uniqueCompleted++
		}
		if messageAcked {
			summary.uniqueAcked++
		}
		if completedForMessage > 1 {
			summary.duplicates += completedForMessage - 1
		}
	}
	return summary
}

func (l *processingLog) missingCompleted(expectedIDs []string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	missing := []string{}
	for _, id := range expectedIDs {
		completed := false
		for _, window := range l.byMessageID[id] {
			if window.completed {
				completed = true
				break
			}
		}
		if !completed {
			missing = append(missing, id)
		}
	}
	return missing
}

func (l *processingLog) overlapViolations() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	violations := []string{}
	for messageID, windows := range l.byMessageID {
		for i := 0; i < len(windows); i++ {
			for j := i + 1; j < len(windows); j++ {
				a := windows[i]
				b := windows[j]
				if a.runnerID == b.runnerID || a.end.IsZero() || b.end.IsZero() {
					continue
				}
				if a.start.Before(b.end) && b.start.Before(a.end) {
					violations = append(violations, fmt.Sprintf(
						"message %s overlapped: %s [%s,%s] vs %s [%s,%s]",
						messageID,
						a.runnerID, a.start.Format(time.RFC3339Nano), a.end.Format(time.RFC3339Nano),
						b.runnerID, b.start.Format(time.RFC3339Nano), b.end.Format(time.RFC3339Nano),
					))
				}
			}
		}
	}
	return violations
}

// completedCounts returns the number of completed processing windows for
// each message ID. Redeliveries therefore appear as counts greater than
// one; the caller classifies whether they are expected crash duplicates.
func (l *processingLog) completedCounts() map[string]int {
	l.mu.Lock()
	defer l.mu.Unlock()
	counts := map[string]int{}
	for messageID, windows := range l.byMessageID {
		for _, window := range windows {
			if window.completed {
				counts[messageID]++
			}
		}
	}
	return counts
}

// completedAfterCount counts the distinct message IDs with at least one
// completed processing window that started strictly after the given time.
func (l *processingLog) completedAfterCount(messageIDs []string, after time.Time) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	count := 0
	for _, messageID := range messageIDs {
		for _, window := range l.byMessageID[messageID] {
			if window.completed && window.start.After(after) {
				count++
				break
			}
		}
	}
	return count
}

type inboxRowState struct {
	ID        string
	Sequence  int64
	NodeID    string
	Status    string
	ClaimedBy string
	MessageID string
}

// loadInboxRowStates reads the durable inbox rows for one workflow,
// optionally filtered to one lifecycle status. The payload envelope is
// decoded only for its message ID; no node execution state is inferred.
func loadInboxRowStates(db *sql.DB, dialect, workflowID, status string) ([]inboxRowState, error) {
	query := "SELECT id, sequence, node_id, status, claimed_by, payload FROM node_inbox_messages WHERE workflow_id = " + placeholder(dialect, 1)
	args := []interface{}{workflowID}
	if status != "" {
		query += " AND status = " + placeholder(dialect, 2)
		args = append(args, status)
	}
	query += " ORDER BY sequence"

	sqlRows, err := db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = sqlRows.Close() }()

	rows := []inboxRowState{}
	for sqlRows.Next() {
		var row inboxRowState
		var claimedBy sql.NullString
		var payload string
		if err := sqlRows.Scan(&row.ID, &row.Sequence, &row.NodeID, &row.Status, &claimedBy, &payload); err != nil {
			return nil, err
		}
		if claimedBy.Valid {
			row.ClaimedBy = claimedBy.String
		}
		var envelope struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal([]byte(payload), &envelope); err == nil {
			row.MessageID = envelope.ID
		}
		rows = append(rows, row)
	}
	if err := sqlRows.Err(); err != nil {
		return nil, err
	}
	return rows, nil
}

// waitForInboxRowCount polls until the workflow's inbox row count
// reaches want or the timeout expires. The last observed count is
// returned so the caller can report a useful failure.
func waitForInboxRowCount(db *sql.DB, dialect, workflowID string, want int, timeout time.Duration) (int, error) {
	deadline := time.Now().Add(timeout)
	last := -1
	for time.Now().Before(deadline) {
		count, err := countInboxRows(db, dialect, workflowID, "")
		if err != nil {
			return count, err
		}
		last = count
		if count == want {
			return count, nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return last, fmt.Errorf("inbox row count did not reach %d within %s (last %d)", want, timeout, last)
}

var errSimulatedCrash = errors.New("simulated runner crash")

type workerOptions struct {
	store        *nodestore.EntityInboxStore
	workflowID   string
	runnerID     string
	claimTTL     time.Duration
	processDelay time.Duration
	log          *processingLog
	total        int
	stop         *atomic.Bool
	crashAfter   int64
	deadline     time.Time
}

func claimWorker(options workerOptions) error {
	if options.stop == nil {
		options.stop = &atomic.Bool{}
	}
	for {
		if options.log.uniqueAckedCount() >= options.total {
			return nil
		}
		if options.stop.Load() {
			return errSimulatedCrash
		}
		if time.Now().After(options.deadline) {
			return fmt.Errorf("runner %s timed out waiting for work to finish", options.runnerID)
		}

		rows, err := options.store.LoadInboxFor(options.workflowID, options.runnerID)
		if err != nil {
			return fmt.Errorf("runner %s load inbox: %w", options.runnerID, err)
		}
		progress := false
		for _, row := range rows {
			if options.log.uniqueAckedCount() >= options.total {
				return nil
			}
			if options.stop.Load() {
				return errSimulatedCrash
			}
			claimed, err := options.store.ClaimInboxItem(options.workflowID, row.ID, options.runnerID, options.claimTTL)
			if err != nil {
				return fmt.Errorf("runner %s claim seq %d: %w", options.runnerID, row.Sequence, err)
			}
			if !claimed {
				continue
			}
			progress = true
			messageID := row.Payload.GetID()
			token, started := options.log.start(messageID, row.Sequence, options.runnerID)

			if options.crashAfter > 0 && started == options.crashAfter {
				// This reproduces a crash after the application-side effect but
				// before the inbox acknowledgement. The row remains claimed and is
				// eligible for redelivery only after its lease expires.
				time.Sleep(options.processDelay)
				options.log.finish(token, true)
				options.stop.Store(true)
				return errSimulatedCrash
			}

			if crashed := simulateProcessing(options, token); crashed {
				return errSimulatedCrash
			}
			if options.stop.Load() {
				// The side-effect completion has already been recorded; skipping
				// the acknowledgement models a crash in the post-process/pre-ack gap.
				return errSimulatedCrash
			}
			if err := options.store.DeleteInboxItem(options.workflowID, row.ID); err != nil {
				return fmt.Errorf("runner %s ack seq %d: %w", options.runnerID, row.Sequence, err)
			}
			options.log.ack(token)
		}
		if !progress {
			time.Sleep(4 * time.Millisecond)
		}
	}
}

func simulateProcessing(options workerOptions, token int64) bool {
	deadline := time.Now().Add(options.processDelay)
	for time.Now().Before(deadline) {
		if options.stop.Load() {
			options.log.finish(token, false)
			return true
		}
		remaining := time.Until(deadline)
		if remaining > 250*time.Microsecond {
			remaining = 250 * time.Microsecond
		}
		time.Sleep(remaining)
	}
	options.log.finish(token, true)
	return false
}

func runWorkerGroup(runnerCount int, runnerPrefix string, target *testDatabase, log *processingLog, total int, claimTTL time.Duration, processDelay time.Duration, crashAfter int64, timeout time.Duration) []error {
	stop := &atomic.Bool{}
	errorsByRunner := make([]error, runnerCount)
	var wg sync.WaitGroup
	for i := 0; i < runnerCount; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			errorsByRunner[i] = claimWorker(workerOptions{
				store:        target.store,
				workflowID:   target.workflow,
				runnerID:     fmt.Sprintf("%s-%d", runnerPrefix, i),
				claimTTL:     claimTTL,
				processDelay: processDelay,
				log:          log,
				total:        total,
				stop:         stop,
				crashAfter:   crashAfter,
				deadline:     time.Now().Add(timeout),
			})
		}()
	}
	wg.Wait()
	return errorsByRunner
}

func placeholder(dialect string, index int) string {
	if dialect == "postgres" {
		return fmt.Sprintf("$%d", index)
	}
	return "?"
}

func countInboxRows(db *sql.DB, dialect, workflowID, status string) (int, error) {
	query := "SELECT COUNT(*) FROM node_inbox_messages WHERE workflow_id = " + placeholder(dialect, 1)
	args := []interface{}{workflowID}
	if status != "" {
		query += " AND status = " + placeholder(dialect, 2)
		args = append(args, status)
	}
	var count int
	if err := db.QueryRow(query, args...).Scan(&count); err != nil {
		return 0, err
	}
	return count, nil
}
