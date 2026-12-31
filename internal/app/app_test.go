package app

import (
	"fmt"
	"testing"
	"time"

	"github.com/dracory/noderun/internal/config"

	_ "modernc.org/sqlite"
)

func newTestConfig(t *testing.T) config.ConfigInterface {
	t.Helper()
	t.Setenv("APP_HOST", "127.0.0.1")
	t.Setenv("APP_PORT", "8080")
	t.Setenv("APP_ENV", "testing")
	t.Setenv("APP_NAME", "NodeRunTest")
	t.Setenv("APP_URL", "http://localhost:8080")
	t.Setenv("APP_DEBUG", "true")
	t.Setenv("NODERUN_DATA_DIR", t.TempDir())
	t.Setenv("DB_DRIVER", "sqlite")
	t.Setenv("DB_DATABASE", fmt.Sprintf("file:noderun_test_%d?mode=memory&cache=shared", time.Now().UnixNano()))
	cfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatalf("config.NewFromEnv failed: %v", err)
	}
	return cfg
}

func TestNew_NilConfig(t *testing.T) {
	_, err := New(nil)
	if err == nil {
		t.Fatal("expected error for nil config")
	}
}

func TestNew_SetsDefaultLogger(t *testing.T) {
	cfg := newTestConfig(t)

	a, err := New(cfg)
	if err != nil {
		t.Fatalf("app.New returned error: %v", err)
	}
	defer func() { _ = a.Close() }()

	if a.GetLogger() == nil {
		t.Fatal("expected app logger to be non-nil right after app.New")
	}
}

func TestNew_SetsConfig(t *testing.T) {
	cfg := newTestConfig(t)

	a, err := New(cfg)
	if err != nil {
		t.Fatalf("app.New returned error: %v", err)
	}
	defer func() { _ = a.Close() }()

	if a.GetConfig() == nil {
		t.Fatal("expected config to be non-nil")
	}
	if a.GetConfig().GetAppName() != "NodeRunTest" {
		t.Errorf("expected app name NodeRunTest, got %q", a.GetConfig().GetAppName())
	}
}

func TestNew_SetsDatabase(t *testing.T) {
	cfg := newTestConfig(t)

	a, err := New(cfg)
	if err != nil {
		t.Fatalf("app.New returned error: %v", err)
	}
	defer func() { _ = a.Close() }()

	if a.GetDatabase() == nil {
		t.Fatal("expected database to be non-nil")
	}
}

func TestNew_SetsNeatDatabase(t *testing.T) {
	cfg := newTestConfig(t)

	a, err := New(cfg)
	if err != nil {
		t.Fatalf("app.New returned error: %v", err)
	}
	defer func() { _ = a.Close() }()

	if a.GetNeatDatabase() == nil {
		t.Fatal("expected neat database to be non-nil")
	}
}

func TestClose_NilReceiverDoesNotPanic(t *testing.T) {
	var a *appImplementation
	if err := a.Close(); err != nil {
		t.Fatalf("expected nil error, got: %v", err)
	}
}

func TestClose_NilDatabaseDoesNotPanic(t *testing.T) {
	a := &appImplementation{}
	if err := a.Close(); err != nil {
		t.Fatalf("expected nil error, got: %v", err)
	}

	if err := a.Close(); err != nil {
		t.Fatalf("expected nil error on repeated close, got: %v", err)
	}
}

func TestClose_ClosesNeatDatabase(t *testing.T) {
	cfg := newTestConfig(t)

	a, err := New(cfg)
	if err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	impl, ok := a.(*appImplementation)
	if !ok {
		t.Fatal("expected *appImplementation")
	}

	if impl.neatDB == nil {
		t.Fatal("expected neatDB to be set")
	}
	if impl.db == nil {
		t.Fatal("expected sql db to be set")
	}

	if err := a.Close(); err != nil {
		t.Fatalf("expected no error, got: %v", err)
	}

	if impl.neatDB != nil {
		t.Error("expected neatDB to be nil after close")
	}
	if impl.db != nil {
		t.Error("expected sql db to be nil after close")
	}
}

func TestSetLogger(t *testing.T) {
	a := &appImplementation{}

	if a.GetLogger() != nil {
		t.Fatal("expected nil logger before SetLogger")
	}

	a.SetLogger(nil)
	if a.GetLogger() != nil {
		t.Fatal("expected nil logger after SetLogger(nil)")
	}
}

func TestSetConfig(t *testing.T) {
	a := &appImplementation{}

	a.SetConfig(newTestConfig(t))
	if a.GetConfig() == nil {
		t.Fatal("GetConfig() returned nil after SetConfig")
	}
	if a.GetConfig().GetAppName() != "NodeRunTest" {
		t.Errorf("expected app name NodeRunTest, got %q", a.GetConfig().GetAppName())
	}
}

func TestTablePrefixNamesEntityTables(t *testing.T) {
	t.Setenv("APP_HOST", "127.0.0.1")
	t.Setenv("APP_PORT", "8080")
	t.Setenv("APP_ENV", "testing")
	t.Setenv("APP_NAME", "NodeRunTest")
	t.Setenv("APP_URL", "http://localhost:8080")
	t.Setenv("NODERUN_DATA_DIR", t.TempDir())
	t.Setenv("DB_DRIVER", "sqlite")
	t.Setenv("DB_DATABASE", ":memory:")
	t.Setenv("DB_PREFIX", "tenant_")
	cfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatalf("config.NewFromEnv failed: %v", err)
	}

	a, err := New(cfg)
	if err != nil {
		t.Fatalf("app.New returned error: %v", err)
	}
	defer func() { _ = a.Close() }()

	var tableName string
	if err := a.GetDatabase().QueryRow("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'tenant_entity'").Scan(&tableName); err != nil {
		t.Fatalf("prefixed entity table missing: %v", err)
	}
	var unprefixed string
	err = a.GetDatabase().QueryRow("SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'entity'").Scan(&unprefixed)
	if err == nil {
		t.Fatal("unprefixed entity table exists despite DB_PREFIX")
	}
}

func TestInstanceRunnerIDIsStableAndPortSpecific(t *testing.T) {
	cfg := config.New()
	cfg.SetAppHost("127.0.0.1")
	cfg.SetAppPort("8080")
	first := instanceRunnerID(cfg)
	if first != instanceRunnerID(cfg) {
		t.Fatal("runner ID is not stable for the same listener")
	}
	cfg.SetAppPort("8081")
	if first == instanceRunnerID(cfg) {
		t.Fatal("runner ID does not change for a different listener port")
	}
}

func TestShutdownWorkflowsWithoutLocalRunsSucceeds(t *testing.T) {
	cfg := newTestConfig(t)
	a, err := New(cfg)
	if err != nil {
		t.Fatalf("app.New returned error: %v", err)
	}
	defer func() { _ = a.Close() }()
	if err := a.ShutdownWorkflows(t.Context()); err != nil {
		t.Fatalf("ShutdownWorkflows without local runs returned error: %v", err)
	}
}
