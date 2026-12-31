package app

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/dracory/noderun/internal/config"
)

func TestNewRefusesNonLoopbackWithoutPassword(t *testing.T) {
	dataDir := t.TempDir()
	t.Setenv("NODERUN_DATA_DIR", dataDir)
	t.Setenv("NODERUN_ADMIN_PASSWORD", "")
	t.Setenv("NODERUN_ADMIN_PASSWORD_HASH", "")
	t.Setenv("APP_HOST", "0.0.0.0")
	t.Setenv("APP_ENV", "testing")
	t.Setenv("DB_DRIVER", "sqlite")
	t.Setenv("DB_DATABASE", filepath.Join(dataDir, "noderun.db"))
	cfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	_, err = New(cfg)
	if err == nil {
		t.Fatal("expected non-loopback startup without a password to fail")
	}
	if !strings.Contains(err.Error(), "non-loopback") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNewAllowsNonLoopbackWithPassword(t *testing.T) {
	dataDir := t.TempDir()
	t.Setenv("NODERUN_DATA_DIR", dataDir)
	t.Setenv("NODERUN_ADMIN_PASSWORD", "test-password")
	t.Setenv("APP_HOST", "0.0.0.0")
	t.Setenv("APP_ENV", "testing")
	t.Setenv("DB_DRIVER", "sqlite")
	t.Setenv("DB_DATABASE", filepath.Join(dataDir, "noderun.db"))
	cfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	a, err := New(cfg)
	if err != nil {
		t.Fatalf("expected non-loopback startup with password to succeed: %v", err)
	}
	defer func() { _ = a.Close() }()
}
