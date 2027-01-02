package main

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/hex"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dracory/noderun/internal/app"
	"github.com/dracory/noderun/internal/config"
	"github.com/dracory/nodestore"
)

func TestBackupCreatesRestorableSQLiteDataDir(t *testing.T) {
	dataDir := t.TempDir()
	dbPath := filepath.Join(dataDir, "noderun.db")
	key := hex.EncodeToString(rotationTestKey(51))
	configureRotationTestEnv(t, dataDir, dbPath, key)

	cfg, err := config.NewFromEnv(config.Overrides{DataDir: dataDir})
	if err != nil {
		t.Fatal(err)
	}
	store, closeStore, err := app.OpenNodeStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	workflow := nodestore.NewWorkflow("Backup Check")
	workflow.SetNodes([]nodestore.NodeInterface{nodestore.NewNode("n1", "inject")})
	if err := store.WorkflowCreate(context.Background(), workflow); err != nil {
		t.Fatal(err)
	}
	if err := closeStore(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataDir, "credentials.key"), []byte("legacy-key-not-printed"), 0o600); err != nil {
		t.Fatal(err)
	}

	parent := filepath.Join(t.TempDir(), "backups")
	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"backup", "--data-dir", dataDir, "--out", parent}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("backup exit = %d, stdout %q stderr %q", code, stdout.String(), stderr.String())
	}
	for _, want := range []string{"backup created:", "database copy:", "legacy credentials.key copied", config.KEY_CREDENTIALS_KEY} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("backup stdout missing %q: %q", want, stdout.String())
		}
	}
	if strings.Contains(stdout.String(), "legacy-key-not-printed") || strings.Contains(stdout.String(), key) {
		t.Fatal("backup output leaked secret material")
	}

	entries, err := os.ReadDir(parent)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("backup entries = %d, want 1", len(entries))
	}
	backupDir := filepath.Join(parent, entries[0].Name())
	info, err := os.Stat(backupDir)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o700 {
		t.Fatalf("backup dir mode = %o, want 700", info.Mode().Perm())
	}
	backupDB := filepath.Join(backupDir, "noderun.db")
	if info, err := os.Stat(backupDB); err != nil {
		t.Fatalf("backup database missing: %v", err)
	} else if info.Mode().Perm() != 0o600 {
		t.Fatalf("backup database mode = %o, want 600", info.Mode().Perm())
	}
	if _, err := os.Stat(filepath.Join(backupDir, "credentials.key")); err != nil {
		t.Fatalf("legacy credentials key was not copied: %v", err)
	}

	db, err := sql.Open("sqlite", backupDB)
	if err != nil {
		t.Fatal(err)
	}
	var tableCount int
	if err := db.QueryRow("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'").Scan(&tableCount); err != nil {
		t.Fatal(err)
	}
	if tableCount == 0 {
		t.Fatal("backup database contains no tables")
	}
	_ = db.Close()

	configureRotationTestEnv(t, backupDir, backupDB, key)
	restoredCfg, err := config.NewFromEnv(config.Overrides{DataDir: backupDir})
	if err != nil {
		t.Fatal(err)
	}
	restoredStore, closeRestored, err := app.OpenNodeStore(restoredCfg)
	if err != nil {
		t.Fatal(err)
	}
	restored, err := restoredStore.WorkflowFindByName(context.Background(), "Backup Check")
	if err != nil {
		t.Fatal(err)
	}
	if restored == nil {
		_ = closeRestored()
		t.Fatal("workflow missing after restore")
	}
	if err := closeRestored(); err != nil {
		t.Fatal(err)
	}
}

func TestBackupRejectsNonSQLiteDriver(t *testing.T) {
	dataDir := t.TempDir()
	configureRotationTestEnv(t, dataDir, filepath.Join(dataDir, "noderun.db"), hex.EncodeToString(rotationTestKey(52)))
	t.Setenv(config.KEY_DEFAULT_DB_DRIVER, "mysql")
	t.Setenv(config.KEY_DEFAULT_DB_HOST, "db.example.invalid")
	t.Setenv(config.KEY_DEFAULT_DB_DATABASE, "noderun")
	t.Setenv(config.KEY_DEFAULT_DB_USERNAME, "noderun")
	t.Setenv(config.KEY_DEFAULT_DB_PASSWORD, "test-password")
	cfg, err := config.NewFromEnv(config.Overrides{DataDir: dataDir})
	if err != nil {
		t.Fatal(err)
	}
	_, err = app.BackupDatabase(cfg, t.TempDir())
	if err == nil || !strings.Contains(err.Error(), "native dump") {
		t.Fatalf("backup error = %v, want native dump guidance", err)
	}
}
