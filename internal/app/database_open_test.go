package app

import (
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestDatabaseDriversRegistered(t *testing.T) {
	for _, driver := range []string{"sqlite", "libsql", "postgres", "mysql"} {
		if !slices.Contains(sql.Drivers(), driver) {
			t.Fatalf("SQL driver %q is not registered", driver)
		}
	}
}

func TestPrepareDatabaseFilesystemLeavesInMemorySQLiteDataDirAbsent(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "missing-data-dir")
	cfg := newCredentialPolicyConfigWithDatabase(t, "testing", dataDir, "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f", ":memory:")
	if err := prepareDatabaseFilesystem(cfg); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dataDir); !os.IsNotExist(err) {
		t.Fatalf("in-memory SQLite created the data directory: %v", err)
	}
}

func TestPrepareDatabaseFilesystemCreatesOnlyCustomSQLiteParent(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "missing-data-dir")
	databaseParent := filepath.Join(t.TempDir(), "database-parent")
	cfg := newCredentialPolicyConfigWithDatabase(t, "testing", dataDir, "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f", filepath.Join(databaseParent, "noderun.db"))
	if err := prepareDatabaseFilesystem(cfg); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(databaseParent); err != nil || !info.IsDir() {
		t.Fatalf("SQLite database parent was not created: %v", err)
	}
	if _, err := os.Stat(dataDir); !os.IsNotExist(err) {
		t.Fatalf("custom SQLite path created the unrelated data directory: %v", err)
	}
}

func TestPrepareDatabaseFilesystemCreatesDefaultSQLiteDataDir(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "missing-data-dir")
	cfg := newCredentialPolicyConfigWithDatabase(t, "testing", dataDir, "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f", "")
	if err := prepareDatabaseFilesystem(cfg); err != nil {
		t.Fatal(err)
	}
	if info, err := os.Stat(dataDir); err != nil || !info.IsDir() {
		t.Fatalf("default SQLite data directory was not created: %v", err)
	}
}
