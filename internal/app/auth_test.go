package app

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dracory/noderun/internal/config"
)

func TestNewRequiresPasswordHash(t *testing.T) {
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
		t.Fatal("expected startup without a password hash to fail")
	}
	if !strings.Contains(err.Error(), "NODERUN_ADMIN_PASSWORD_HASH") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNewRejectsMissingHashBeforeCreatingDataDir(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "missing-data-dir")
	t.Setenv("NODERUN_DATA_DIR", dataDir)
	t.Setenv("NODERUN_ADMIN_PASSWORD", "")
	t.Setenv("NODERUN_ADMIN_PASSWORD_HASH", "")
	t.Setenv("APP_ENV", "testing")
	t.Setenv("DB_DRIVER", "sqlite")
	t.Setenv("DB_DATABASE", filepath.Join(dataDir, "noderun.db"))
	cfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	_, err = New(cfg)
	if err == nil || !strings.Contains(err.Error(), "NODERUN_ADMIN_PASSWORD_HASH") {
		t.Fatalf("unexpected error: %v", err)
	}
	if _, statErr := os.Stat(dataDir); !os.IsNotExist(statErr) {
		t.Fatalf("invalid auth configuration created the data directory: %v", statErr)
	}
}

func TestNewRejectsLegacyPlaintextPassword(t *testing.T) {
	dataDir := t.TempDir()
	t.Setenv("NODERUN_DATA_DIR", dataDir)
	t.Setenv("NODERUN_ADMIN_PASSWORD", "test-password")
	t.Setenv("NODERUN_ADMIN_PASSWORD_HASH", "$2a$10$RRomtrADL7RWv6Hb.ZK/FOXqRLy4sH1ju85mvfHUFJcwZ9I.fkRjq")
	t.Setenv("APP_ENV", "testing")
	t.Setenv("DB_DRIVER", "sqlite")
	t.Setenv("DB_DATABASE", filepath.Join(dataDir, "noderun.db"))
	cfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	_, err = New(cfg)
	if err == nil || !strings.Contains(err.Error(), "no longer supported") {
		t.Fatalf("unexpected error: %v", err)
	}
}

func TestNewAllowsNonLoopbackWithPassword(t *testing.T) {
	dataDir := t.TempDir()
	t.Setenv("NODERUN_DATA_DIR", dataDir)
	t.Setenv("NODERUN_ADMIN_PASSWORD", "")
	t.Setenv("NODERUN_ADMIN_PASSWORD_HASH", "$2a$10$RRomtrADL7RWv6Hb.ZK/FOXqRLy4sH1ju85mvfHUFJcwZ9I.fkRjq")
	t.Setenv("NODERUN_CREDENTIALS_KEY", "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f")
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
