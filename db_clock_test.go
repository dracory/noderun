package noderunner

import (
	"database/sql"
	"testing"
	"time"

	"github.com/dracory/nodestore"
	_ "modernc.org/sqlite"
)

func newDatabaseClockTestDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	// A pooled sqlite :memory: opens a fresh empty database per connection.
	db.SetMaxOpenConns(1)
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func TestProbeDatabaseClockSQLite(t *testing.T) {
	db := newDatabaseClockTestDB(t)
	probed, err := probeDatabaseClock(db)
	if err != nil {
		t.Fatalf("probe SQLite database clock: %v", err)
	}
	if delta := time.Since(probed); delta < -5*time.Second || delta > 5*time.Second {
		t.Fatalf("SQLite clock probe differs from host by %s; embedded SQLite should share the host clock", delta)
	}
}

func TestNormalizeDatabaseClockValue(t *testing.T) {
	inputs := []any{
		"2026-11-28 20:19:38",
		[]byte("2026-11-28 20:19:38"),
		"2026-11-28 20:19:38.619619+00",
		"2026-11-28 20:19:38.619619+00:00",
		time.Date(2026, 11, 28, 20, 19, 38, 619619000, time.UTC),
	}
	for _, input := range inputs {
		parsed, err := normalizeDatabaseClockValue(input)
		if err != nil {
			t.Fatalf("normalize %T %#v: %v", input, input, err)
		}
		if parsed.Location() != time.UTC {
			t.Fatalf("normalize %T %#v returned non-UTC location %s", input, input, parsed.Location())
		}
	}
}

func TestPortableSQLProbeTimeIsConservativeAtSecondBoundary(t *testing.T) {
	for _, nanos := range []int{0, 123456789} {
		now := time.Date(2026, 11, 28, 20, 19, 38, nanos, time.UTC)
		expiry := formatPortableSQLTime(now)
		probe := formatPortableSQLProbeTime(now)
		if !portableSQLTimeExpired(expiry, now) {
			t.Fatalf("same-second expiry %q was not expired at %s", expiry, now.Format(time.RFC3339Nano))
		}
		if !(expiry < probe) {
			t.Fatalf("prefilter probe %q does not conservatively include same-second expiry %q", probe, expiry)
		}
	}
}

// TestNeatInboxStoreExpiryUsesDatabaseClockProbe uses a database-clock double
// far in the past. If either the expiry write or the claimability decision used
// the host clock, the row written with a year-2000 expiry would look expired;
// with the probed clock it remains live until the probed time passes its TTL.
func TestNeatInboxStoreExpiryUsesDatabaseClockProbe(t *testing.T) {
	db := newDatabaseClockTestDB(t)
	store, err := NewNeatInboxStore(db)
	if err != nil {
		t.Fatalf("NewNeatInboxStore: %v", err)
	}

	probedNow := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	probeCalls := 0
	store.clockProbe = func() (time.Time, error) {
		probeCalls++
		return probedNow, nil
	}

	item := &DurableInboxItem{
		WorkflowID: "clock-wf",
		NodeID:     "node",
		Payload:    nodestore.NewMessage().SetID("clock-msg").SetPayload("clock"),
	}
	if err := store.SaveInboxItem(item); err != nil {
		t.Fatalf("save inbox item: %v", err)
	}
	for _, id := range []string{"clock-extra-1", "clock-extra-2"} {
		extra := &DurableInboxItem{
			WorkflowID: item.WorkflowID,
			NodeID:     item.NodeID,
			Payload:    nodestore.NewMessage().SetID(id).SetPayload(id),
		}
		if err := store.SaveInboxItem(extra); err != nil {
			t.Fatalf("save additional inbox item %s: %v", id, err)
		}
	}
	claimed, err := store.ClaimInboxItem(item.WorkflowID, item.ID, "runner-a", time.Hour)
	if err != nil || !claimed {
		t.Fatalf("initial claim: claimed=%v err=%v", claimed, err)
	}
	if probeCalls != 1 {
		t.Fatalf("initial claim probe calls = %d, want 1", probeCalls)
	}

	probesBeforeLoad := probeCalls
	rows, err := store.LoadInboxFor(item.WorkflowID, "runner-b")
	if err != nil {
		t.Fatalf("load for rival: %v", err)
	}
	if len(rows) != 2 {
		t.Fatalf("rival load row count = %d, want the 2 unclaimed rows only", len(rows))
	}
	for _, row := range rows {
		if row.Sequence == item.Sequence {
			t.Fatal("rival saw the live claim under the probed database clock")
		}
	}
	if got := probeCalls - probesBeforeLoad; got != 1 {
		t.Fatalf("load probe calls = %d, want exactly 1 for the multi-row drain batch", got)
	}
	claimed, err = store.ClaimInboxItem(item.WorkflowID, item.ID, "runner-b", time.Hour)
	if err != nil {
		t.Fatalf("rival claim before probed expiry: %v", err)
	}
	if claimed {
		t.Fatal("rival claimed a row still live under the probed database clock")
	}

	probedNow = probedNow.Add(2 * time.Hour)
	rows, err = store.LoadInboxFor(item.WorkflowID, "runner-b")
	if err != nil {
		t.Fatalf("load after probed expiry: %v", err)
	}
	if len(rows) != 3 {
		t.Fatalf("expired row count under probed clock = %d, want all 3 rows", len(rows))
	}
	foundExpired := false
	for _, row := range rows {
		if row.Sequence == item.Sequence {
			foundExpired = true
		}
	}
	if !foundExpired {
		t.Fatal("expired row absent after the probed database clock passed its TTL")
	}
	claimed, err = store.ClaimInboxItem(item.WorkflowID, item.ID, "runner-b", time.Hour)
	if err != nil || !claimed {
		t.Fatalf("rival takeover after probed expiry: claimed=%v err=%v", claimed, err)
	}
}

// TestNeatLeaseStoreExpiryUsesDatabaseClockProbe is the same host-versus-
// database-clock proof for workflow leases: the year-2000 lease must stay live
// while the probed database clock is within its TTL, even though the host clock
// is decades later.
func TestNeatLeaseStoreExpiryUsesDatabaseClockProbe(t *testing.T) {
	db := newDatabaseClockTestDB(t)
	store, err := NewNeatLeaseStore(db)
	if err != nil {
		t.Fatalf("NewNeatLeaseStore: %v", err)
	}

	probedNow := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	probeCalls := 0
	store.clockProbe = func() (time.Time, error) {
		probeCalls++
		return probedNow, nil
	}

	held, holder, err := store.ClaimLease("clock-lease", "runner-a", time.Hour)
	if err != nil || !held || holder != "" {
		t.Fatalf("initial lease claim: held=%v holder=%q err=%v", held, holder, err)
	}
	held, holder, err = store.ClaimLease("clock-lease", "runner-b", time.Hour)
	if err != nil {
		t.Fatalf("rival lease claim before probed expiry: %v", err)
	}
	if held || holder != "runner-a" {
		t.Fatalf("rival lease claim before probed expiry: held=%v holder=%q, want false/runner-a", held, holder)
	}

	probedNow = probedNow.Add(2 * time.Hour)
	held, holder, err = store.ClaimLease("clock-lease", "runner-b", time.Hour)
	if err != nil || !held || holder != "" {
		t.Fatalf("rival takeover after probed expiry: held=%v holder=%q err=%v", held, holder, err)
	}
	if probeCalls != 3 {
		t.Fatalf("lease probe calls = %d, want one per claim batch (3)", probeCalls)
	}
}
