package app

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/dracory/noderun/internal/auth"
	"github.com/dracory/noderun/internal/config"

	"github.com/dracory/nodebase"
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
	t.Setenv("NODERUN_ADMIN_PASSWORD", "")
	t.Setenv("NODERUN_ADMIN_PASSWORD_HASH", "$2a$10$RRomtrADL7RWv6Hb.ZK/FOXqRLy4sH1ju85mvfHUFJcwZ9I.fkRjq")
	t.Setenv("NODERUN_CREDENTIALS_KEY", "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f")
	t.Setenv("DB_DRIVER", "sqlite")
	t.Setenv("DB_DATABASE", fmt.Sprintf("file:noderun_test_%d?mode=memory&cache=shared", time.Now().UnixNano()))
	cfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatalf("config.NewFromEnv failed: %v", err)
	}
	return cfg
}

func TestSQLiteLikeFilePathOnlyForFileBackedSQLite(t *testing.T) {
	newConfig := func(driver, database string) config.ConfigInterface {
		t.Helper()
		t.Setenv("NODERUN_DATA_DIR", t.TempDir())
		t.Setenv("DB_DRIVER", driver)
		t.Setenv("DB_DATABASE", database)
		t.Setenv("DB_HOST", "127.0.0.1")
		t.Setenv("DB_USERNAME", "noderun")
		t.Setenv("DB_PASSWORD", "secret")
		cfg, err := config.NewFromEnv()
		if err != nil {
			t.Fatal(err)
		}
		return cfg
	}

	t.Run("sqlite file", func(t *testing.T) {
		cfg := newConfig("sqlite", filepath.Join(t.TempDir(), "noderun.db"))
		conn := cfg.GetDatabaseConnectionByName(cfg.GetDatabaseDefaultConnection())
		if sqliteLikeFilePath(conn) == "" {
			t.Fatal("file-backed SQLite database path was not detected")
		}
	})
	t.Run("server database", func(t *testing.T) {
		cfg := newConfig("mysql", "noderun")
		conn := cfg.GetDatabaseConnectionByName(cfg.GetDatabaseDefaultConnection())
		if sqliteLikeFilePath(conn) != "" {
			t.Fatal("server database produced a local file path")
		}
	})
}

func TestServerDatabaseMigrationLeavesMissingDataDirUntouched(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "missing-data-dir")
	t.Setenv("NODERUN_DATA_DIR", dataDir)
	t.Setenv("DB_DRIVER", "mysql")
	t.Setenv("DB_HOST", "127.0.0.1")
	t.Setenv("DB_PORT", "1")
	t.Setenv("DB_DATABASE", "noderun")
	t.Setenv("DB_USERNAME", "noderun")
	t.Setenv("DB_PASSWORD", "secret")
	cfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if err := MigrateDatabase(cfg); err == nil {
		t.Fatal("migration unexpectedly reached the unavailable test database")
	}
	if _, err := os.Stat(dataDir); !os.IsNotExist(err) {
		t.Fatalf("server database migration created the data directory: %v", err)
	}
}

func TestNew_NilConfig(t *testing.T) {
	_, err := New(nil)
	if err == nil {
		t.Fatal("expected error for nil config")
	}
}

func TestNewRedactsAdminSessionCookieByDefault(t *testing.T) {
	cfg := newTestConfig(t)
	a, err := New(cfg)
	if err != nil {
		t.Fatalf("app.New returned error: %v", err)
	}
	defer func() { _ = a.Close() }()

	want := auth.SessionCookieName(cfg.GetAppUrl())
	got := a.GetWorkflowEngine().RedactedHTTPRequestCookies
	if len(got) != 1 || got[0] != want {
		t.Fatalf("redacted cookies = %v, want [%q]", got, want)
	}
}

func TestNewExposeAdminSessionCookieEscapeHatch(t *testing.T) {
	t.Setenv(config.KEY_EXPOSE_ADMIN_SESSION_COOKIE, "true")
	cfg := newTestConfig(t)
	a, err := New(cfg)
	if err != nil {
		t.Fatalf("app.New returned error: %v", err)
	}
	defer func() { _ = a.Close() }()

	if got := a.GetWorkflowEngine().RedactedHTTPRequestCookies; len(got) != 0 {
		t.Fatalf("redacted cookies = %v, want none with escape hatch", got)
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

func TestNewSeedsGlobalBaseURL(t *testing.T) {
	cfg := newTestConfig(t)

	a, err := New(cfg)
	if err != nil {
		t.Fatalf("app.New returned error: %v", err)
	}
	defer func() { _ = a.Close() }()

	engine := a.GetWorkflowEngine()
	if engine == nil {
		t.Fatal("expected workflow engine to be non-nil")
	}
	if engine.ContextStore == nil {
		t.Fatal("expected nodeadmin to install the persistent context store before seeding")
	}
	value, ok, err := engine.ResolvedContextStore().GetContext(nodebase.ContextScopeGlobal, "", "base_url")
	if err != nil {
		t.Fatalf("read global base_url: %v", err)
	}
	if !ok {
		t.Fatal("global base_url was not seeded")
	}
	if value != cfg.GetAppUrl() {
		t.Fatalf("expected global base_url %q, got %#v", cfg.GetAppUrl(), value)
	}
}

func TestNewWiresEngineSafetyConfig(t *testing.T) {
	root := filepath.Join(t.TempDir(), "files")
	t.Setenv(config.KEY_FILE_ROOT, root)
	t.Setenv(config.KEY_ALLOW_EXEC, "1")
	t.Setenv(config.KEY_MAX_STEPS, "321")
	cfg := newTestConfig(t)

	a, err := New(cfg)
	if err != nil {
		t.Fatalf("app.New returned error: %v", err)
	}
	defer func() { _ = a.Close() }()

	engine := a.GetWorkflowEngine()
	if engine.FileRoot != root || engine.FileAccessMode() != nodebase.FileAccessConfined {
		t.Fatalf("file policy = root %q mode %s", engine.FileRoot, engine.FileAccessMode())
	}
	if !engine.AllowExec || engine.MaxSteps != 321 {
		t.Fatalf("engine limits = exec %v steps %d", engine.AllowExec, engine.MaxSteps)
	}
	info, err := os.Stat(root)
	if err != nil || !info.IsDir() {
		t.Fatalf("file root was not created: %v", err)
	}
	if info.Mode().Perm() != 0o700 {
		t.Fatalf("file root mode = %o, want 700", info.Mode().Perm())
	}
}

func TestNewPreservesExistingFileRootPermissionsWithDotDot(t *testing.T) {
	shared := filepath.Join(t.TempDir(), "shared")
	if err := os.Mkdir(shared, 0o770); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(shared, 0o770); err != nil {
		t.Fatal(err)
	}
	t.Setenv(config.KEY_FILE_ROOT, filepath.Join(shared, "missing", ".."))
	cfg := newTestConfig(t)

	a, err := New(cfg)
	if err != nil {
		t.Fatalf("app.New returned error: %v", err)
	}
	defer func() { _ = a.Close() }()

	info, err := os.Stat(shared)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o770 {
		t.Fatalf("existing root mode = %o, want preserved 770", info.Mode().Perm())
	}
	if got := a.GetWorkflowEngine().FileRoot; got != shared {
		t.Fatalf("engine root = %q, want normalized %q", got, shared)
	}
}

func TestNewResolvesSymlinkedFileRootParent(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlink creation requires platform privileges")
	}
	base := t.TempDir()
	realChild := filepath.Join(base, "real-child")
	if err := os.Mkdir(realChild, 0o700); err != nil {
		t.Fatal(err)
	}
	linkChild := filepath.Join(base, "link-child")
	if err := os.Symlink(realChild, linkChild); err != nil {
		t.Fatal(err)
	}
	t.Setenv(config.KEY_FILE_ROOT, filepath.Join(linkChild, "..", "files"))
	cfg := newTestConfig(t)

	a, err := New(cfg)
	if err != nil {
		t.Fatalf("app.New returned error: %v", err)
	}
	defer func() { _ = a.Close() }()

	want := filepath.Join(base, "files")
	if got := a.GetWorkflowEngine().FileRoot; got != want {
		t.Fatalf("engine root = %q, want filesystem-resolved %q", got, want)
	}
	info, err := os.Stat(want)
	if err != nil || !info.IsDir() {
		t.Fatalf("resolved file root was not created: %v", err)
	}
}

func TestNewDisablesFilesystemByDefault(t *testing.T) {
	cfg := newTestConfig(t)

	a, err := New(cfg)
	if err != nil {
		t.Fatalf("app.New returned error: %v", err)
	}
	defer func() { _ = a.Close() }()

	engine := a.GetWorkflowEngine()
	if engine.FileRoot != "" || engine.FileAccessMode() != nodebase.FileAccessDisabled {
		t.Fatalf("default file policy = root %q mode %s", engine.FileRoot, engine.FileAccessMode())
	}
	if engine.AllowExec {
		t.Fatal("exec nodes should remain disabled by default")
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
	t.Setenv("NODERUN_ADMIN_PASSWORD", "")
	t.Setenv("NODERUN_ADMIN_PASSWORD_HASH", "$2a$10$RRomtrADL7RWv6Hb.ZK/FOXqRLy4sH1ju85mvfHUFJcwZ9I.fkRjq")
	t.Setenv("NODERUN_CREDENTIALS_KEY", "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f")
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
