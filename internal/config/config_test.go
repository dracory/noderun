package config

import (
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dracory/env"
	neatdb "github.com/dracory/neat/database/db"
)

func clearConfigEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{
		KEY_APP_HOST, KEY_APP_PORT, KEY_APP_ENVIRONMENT, KEY_APP_NAME, KEY_APP_URL, KEY_APP_DEBUG,
		KEY_DATA_DIR, KEY_CREDENTIALS_KEY, KEY_CREDENTIALS_KEYRING, KEY_ADMIN_PASSWORD, KEY_ADMIN_PASSWORD_HASH, KEY_TLS_CERT_FILE, KEY_TLS_KEY_FILE, KEY_TRUST_PROXY,
		KEY_ALLOW_INSECURE_HTTP, KEY_SECURE_COOKIES, KEY_EXPOSE_ADMIN_SESSION_COOKIE, KEY_HTTP_READ_TIMEOUT_SECONDS, KEY_HTTP_WRITE_TIMEOUT_SECONDS,
		KEY_FILE_ROOT, KEY_FILE_ROOT_UNRESTRICTED, KEY_ALLOW_EXEC, KEY_MAX_STEPS,
		KEY_DEFAULT_DB_DRIVER, KEY_DEFAULT_DB_DATABASE, KEY_DEFAULT_DB_HOST, KEY_DEFAULT_DB_PORT,
		KEY_DEFAULT_DB_USERNAME, KEY_DEFAULT_DB_PASSWORD, KEY_DEFAULT_DB_DSN, KEY_DEFAULT_DB_SSL_MODE,
	} {
		value, existed := os.LookupEnv(key)
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if existed {
				_ = os.Setenv(key, value)
			} else {
				_ = os.Unsetenv(key)
			}
		})
	}
}

func TestNew(t *testing.T) {
	cfg := New()
	if cfg == nil {
		t.Fatal("New() returned nil")
	}
	if cfg.GetAppName() != "" {
		t.Errorf("expected empty app name, got %q", cfg.GetAppName())
	}
}

func TestNewFromEnvDefaults(t *testing.T) {
	clearConfigEnv(t)
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatalf("NewFromEnv() failed: %v", err)
	}
	if cfg.GetAppHost() != "127.0.0.1" {
		t.Errorf("host = %q, want loopback default", cfg.GetAppHost())
	}
	if cfg.GetAppPort() != "8080" {
		t.Errorf("port = %q, want 8080", cfg.GetAppPort())
	}
	if cfg.GetAppEnv() != APP_ENVIRONMENT_LOCAL {
		t.Errorf("env = %q, want local", cfg.GetAppEnv())
	}
	if cfg.GetHTTPReadTimeoutSeconds() != 30 {
		t.Errorf("HTTP read timeout = %d, want 30", cfg.GetHTTPReadTimeoutSeconds())
	}
	if cfg.GetHTTPWriteTimeoutSeconds() != 0 {
		t.Errorf("HTTP write timeout = %d, want disabled default", cfg.GetHTTPWriteTimeoutSeconds())
	}
	if cfg.GetAllowInsecureHTTP() || cfg.GetSecureCookies() != "" || cfg.GetExposeAdminSessionCookie() {
		t.Errorf("security policy defaults = insecure %v secure-cookies %q expose-session %v", cfg.GetAllowInsecureHTTP(), cfg.GetSecureCookies(), cfg.GetExposeAdminSessionCookie())
	}
	if cfg.GetFileRoot() != "" || cfg.GetFileRootUnrestricted() || cfg.GetAllowExec() || cfg.GetMaxSteps() != 0 {
		t.Errorf("engine safety defaults = root %q unrestricted %v exec %v steps %d", cfg.GetFileRoot(), cfg.GetFileRootUnrestricted(), cfg.GetAllowExec(), cfg.GetMaxSteps())
	}
	conn := cfg.GetDatabaseConnectionByName("default")
	if conn.GetDriver() != "sqlite" {
		t.Errorf("driver = %q, want sqlite", conn.GetDriver())
	}
	if conn.GetDatabase() != filepath.Join(cfg.GetDataDir(), "noderun.db") {
		t.Errorf("database = %q, want data-dir noderun.db", conn.GetDatabase())
	}
}

func TestNewFromEnvEnvironmentValues(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_APP_HOST, "localhost")
	t.Setenv(KEY_APP_PORT, "18080")
	t.Setenv(KEY_APP_ENVIRONMENT, "testing")
	t.Setenv(KEY_APP_NAME, "TestApp")
	t.Setenv(KEY_APP_URL, "http://test.example.com")
	t.Setenv(KEY_APP_DEBUG, "true")
	t.Setenv(KEY_DATA_DIR, t.TempDir())
	t.Setenv(KEY_DEFAULT_DB_DRIVER, "sqlite")
	t.Setenv(KEY_DEFAULT_DB_DATABASE, ":memory:")

	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatalf("NewFromEnv() failed: %v", err)
	}
	if cfg.GetAppHost() != "localhost" || cfg.GetAppPort() != "18080" {
		t.Errorf("unexpected listen %s:%s", cfg.GetAppHost(), cfg.GetAppPort())
	}
	if cfg.GetAppName() != "TestApp" || cfg.GetAppUrl() != "http://test.example.com" {
		t.Errorf("unexpected app identity %q %q", cfg.GetAppName(), cfg.GetAppUrl())
	}
	if !cfg.GetAppDebug() {
		t.Error("GetAppDebug() = false, want true")
	}
}

func TestNewFromEnvEngineSafetyValues(t *testing.T) {
	clearConfigEnv(t)
	root := t.TempDir()
	t.Setenv(KEY_FILE_ROOT, root)
	t.Setenv(KEY_ALLOW_EXEC, "1")
	t.Setenv(KEY_MAX_STEPS, "123")
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatalf("NewFromEnv() failed: %v", err)
	}
	if cfg.GetFileRoot() != root || !cfg.GetAllowExec() || cfg.GetMaxSteps() != 123 {
		t.Fatalf("engine safety values = root %q exec %v steps %d", cfg.GetFileRoot(), cfg.GetAllowExec(), cfg.GetMaxSteps())
	}
}

func TestNewFromEnvRejectsRelativeFileRoot(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_FILE_ROOT, "relative/path")
	if _, err := NewFromEnv(); err == nil || !strings.Contains(err.Error(), KEY_FILE_ROOT) {
		t.Fatalf("NewFromEnv error = %v, want file root validation", err)
	}
}

func TestNewFromEnvRejectsFileRootWithUnrestricted(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_FILE_ROOT, t.TempDir())
	t.Setenv(KEY_FILE_ROOT_UNRESTRICTED, "true")
	if _, err := NewFromEnv(); err == nil || !strings.Contains(err.Error(), KEY_FILE_ROOT_UNRESTRICTED) {
		t.Fatalf("NewFromEnv error = %v, want conflicting file access validation", err)
	}
}

func TestNewFromEnvRejectsInvalidEngineLimit(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_MAX_STEPS, "not-an-int")
	if _, err := NewFromEnv(); err == nil || !strings.Contains(err.Error(), KEY_MAX_STEPS) {
		t.Fatalf("NewFromEnv error = %v, want max steps validation", err)
	}
}

func TestNewFromEnvCLIOverridesEnvironment(t *testing.T) {
	clearConfigEnv(t)
	dataDir := t.TempDir()
	t.Setenv(KEY_APP_HOST, "example.test")
	t.Setenv(KEY_APP_PORT, "9000")
	t.Setenv(KEY_DATA_DIR, dataDir)

	cfg, err := NewFromEnv(Overrides{Host: "127.0.0.1", Port: "0", DataDir: dataDir})
	if err != nil {
		t.Fatalf("NewFromEnv() failed: %v", err)
	}
	if cfg.GetAppHost() != "127.0.0.1" || cfg.GetAppPort() != "0" {
		t.Errorf("CLI override not applied: %s:%s", cfg.GetAppHost(), cfg.GetAppPort())
	}
}

func TestDotEnvDoesNotOverrideProcessEnvironment(t *testing.T) {
	clearConfigEnv(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".env"), []byte("APP_PORT=1111\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	t.Setenv(KEY_APP_PORT, "2222")

	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatalf("NewFromEnv() failed: %v", err)
	}
	if cfg.GetAppPort() != "2222" {
		t.Fatalf("port = %q, want process environment to win", cfg.GetAppPort())
	}
}

func TestDotEnvSuppliesValues(t *testing.T) {
	clearConfigEnv(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".env"), []byte("APP_PORT=1111\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)

	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatalf("NewFromEnv() failed: %v", err)
	}
	if cfg.GetAppPort() != "1111" {
		t.Fatalf("port = %q, want .env value", cfg.GetAppPort())
	}
}

func TestNewFromEnvRejectsInvalidPort(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_APP_PORT, "99999")
	_, err := NewFromEnv()
	if err == nil {
		t.Fatal("NewFromEnv() should fail for invalid port")
	}
}

func TestNewFromEnvPostgresMissingConnectionDetails(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_DEFAULT_DB_DRIVER, "postgres")
	t.Setenv(KEY_DEFAULT_DB_DATABASE, "testdb")
	_, err := NewFromEnv()
	if err == nil {
		t.Fatal("NewFromEnv() should fail when postgres driver is missing connection details")
	}

	verr, ok := err.(env.ValidationError)
	if !ok {
		t.Fatalf("expected env.ValidationError, got %T", err)
	}
	if len(verr.Errors()) < 2 {
		t.Errorf("expected at least 2 validation errors for postgres, got %d", len(verr.Errors()))
	}
}

func TestNewFromEnvPreservesLegacyAdminPasswordWhitespace(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_ADMIN_PASSWORD, " secret passphrase ")
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatalf("NewFromEnv() failed: %v", err)
	}
	if cfg.GetAdminPassword() != " secret passphrase " {
		t.Fatalf("admin password = %q, want exact whitespace preserved", cfg.GetAdminPassword())
	}
}

func TestNewFromEnvTLSConfig(t *testing.T) {
	clearConfigEnv(t)
	dir := t.TempDir()
	cert := filepath.Join(dir, "cert.pem")
	key := filepath.Join(dir, "key.pem")
	for _, path := range []string{cert, key} {
		if err := os.WriteFile(path, []byte("test"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv(KEY_TLS_CERT_FILE, cert)
	t.Setenv(KEY_TLS_KEY_FILE, key)
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatalf("NewFromEnv() failed: %v", err)
	}
	if cfg.GetTLSCertFile() != cert || cfg.GetTLSKeyFile() != key {
		t.Fatalf("unexpected TLS files %q %q", cfg.GetTLSCertFile(), cfg.GetTLSKeyFile())
	}
	if cfg.GetAppUrl() != "https://127.0.0.1:8080" {
		t.Fatalf("app url = %q, want https default", cfg.GetAppUrl())
	}
}

func TestNewFromEnvRejectsPartialTLSConfig(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_TLS_CERT_FILE, filepath.Join(t.TempDir(), "cert.pem"))
	_, err := NewFromEnv()
	if err == nil {
		t.Fatal("NewFromEnv() should fail when only one TLS file is set")
	}
}

func TestInMemorySQLiteDisablesConnectionExpiry(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv("NODERUN_DATA_DIR", t.TempDir())
	t.Setenv("DB_DRIVER", "sqlite")
	t.Setenv("DB_DATABASE", ":memory:")
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	conn := cfg.GetDatabaseConnectionByName("default")
	if conn.GetConnMaxLifetimeSeconds() != 0 || conn.GetConnMaxIdleTimeSeconds() != 0 {
		t.Fatalf("in-memory sqlite expiry = (%d,%d), want zero", conn.GetConnMaxLifetimeSeconds(), conn.GetConnMaxIdleTimeSeconds())
	}
	if conn.GetMaxOpenConns() != 1 || conn.GetMaxIdleConns() != 1 {
		t.Fatalf("in-memory sqlite pool = (%d,%d), want single connection", conn.GetMaxOpenConns(), conn.GetMaxIdleConns())
	}
}

func TestUnsupportedDriverFailsValidation(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv("NODERUN_DATA_DIR", t.TempDir())
	t.Setenv("DB_DRIVER", "mssql")
	if _, err := NewFromEnv(); err == nil || !strings.Contains(err.Error(), "DB_DRIVER") {
		t.Fatalf("NewFromEnv error = %v, want DB_DRIVER validation", err)
	}
}

func TestNetworkDatabaseDsnSkipsHostUserValidation(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv("NODERUN_DATA_DIR", t.TempDir())
	t.Setenv("DB_DRIVER", "postgres")
	t.Setenv("DB_DSN", "postgres://user:pass@db.example:5432/noderun?sslmode=require")
	if _, err := NewFromEnv(); err != nil {
		t.Fatalf("NewFromEnv with DSN error = %v", err)
	}
}

func TestTursoRequiresDatabaseOrDsn(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv("NODERUN_DATA_DIR", t.TempDir())
	t.Setenv("DB_DRIVER", "turso")
	if _, err := NewFromEnv(); err == nil || !strings.Contains(err.Error(), "DB_DATABASE") {
		t.Fatalf("NewFromEnv error = %v, want DB_DATABASE validation", err)
	}
}

func TestNewFromEnvTrustProxy(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_TRUST_PROXY, "true")
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.GetTrustProxy() {
		t.Fatal("trust proxy setting was not loaded")
	}
}

func TestNewFromEnvSecurityPolicyValues(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_ALLOW_INSECURE_HTTP, "true")
	t.Setenv(KEY_SECURE_COOKIES, "true")
	t.Setenv(KEY_EXPOSE_ADMIN_SESSION_COOKIE, "1")
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if !cfg.GetAllowInsecureHTTP() || cfg.GetSecureCookies() != "true" || !cfg.GetExposeAdminSessionCookie() {
		t.Fatalf("security policy values = insecure %v secure-cookies %q expose-session %v", cfg.GetAllowInsecureHTTP(), cfg.GetSecureCookies(), cfg.GetExposeAdminSessionCookie())
	}
}

func TestNewFromEnvSecureCookiesFalse(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_SECURE_COOKIES, "false")
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GetSecureCookies() != "false" {
		t.Fatalf("secure-cookies override = %q, want false", cfg.GetSecureCookies())
	}
}

func TestNewFromEnvRejectsMalformedSecureCookies(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_SECURE_COOKIES, "sometimes")
	if _, err := NewFromEnv(); err == nil || !strings.Contains(err.Error(), KEY_SECURE_COOKIES) {
		t.Fatalf("NewFromEnv error = %v, want secure-cookies validation", err)
	}
}

func TestNewFromEnvHTTPWriteTimeout(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_HTTP_WRITE_TIMEOUT_SECONDS, "120")
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GetHTTPWriteTimeoutSeconds() != 120 {
		t.Fatalf("HTTP write timeout = %d, want 120", cfg.GetHTTPWriteTimeoutSeconds())
	}
}

func TestNewFromEnvRejectsMalformedHTTPWriteTimeout(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_HTTP_WRITE_TIMEOUT_SECONDS, "2m")
	if _, err := NewFromEnv(); err == nil || !strings.Contains(err.Error(), KEY_HTTP_WRITE_TIMEOUT_SECONDS) {
		t.Fatalf("NewFromEnv error = %v, want HTTP write timeout validation", err)
	}
}

func TestNewFromEnvRejectsNegativeHTTPWriteTimeout(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_HTTP_WRITE_TIMEOUT_SECONDS, "-1")
	if _, err := NewFromEnv(); err == nil || !strings.Contains(err.Error(), KEY_HTTP_WRITE_TIMEOUT_SECONDS) {
		t.Fatalf("NewFromEnv error = %v, want HTTP write timeout validation", err)
	}
}

func TestNewFromEnvHTTPReadTimeout(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_HTTP_READ_TIMEOUT_SECONDS, "120")
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GetHTTPReadTimeoutSeconds() != 120 {
		t.Fatalf("HTTP read timeout = %d, want 120", cfg.GetHTTPReadTimeoutSeconds())
	}
}

func TestNewFromEnvRejectsMalformedHTTPReadTimeout(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_HTTP_READ_TIMEOUT_SECONDS, "2m")
	if _, err := NewFromEnv(); err == nil || !strings.Contains(err.Error(), KEY_HTTP_READ_TIMEOUT_SECONDS) {
		t.Fatalf("NewFromEnv error = %v, want HTTP read timeout validation", err)
	}
}

func TestNewFromEnvAllowsZeroHTTPReadTimeout(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_HTTP_READ_TIMEOUT_SECONDS, "0")
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.GetHTTPReadTimeoutSeconds() != 0 {
		t.Fatalf("HTTP read timeout = %d, want explicit zero", cfg.GetHTTPReadTimeoutSeconds())
	}
}

func TestNewFromEnvRejectsNegativeHTTPReadTimeout(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_HTTP_READ_TIMEOUT_SECONDS, "-1")
	if _, err := NewFromEnv(); err == nil || !strings.Contains(err.Error(), KEY_HTTP_READ_TIMEOUT_SECONDS) {
		t.Fatalf("NewFromEnv error = %v, want HTTP read timeout validation", err)
	}
}

func TestNewFromEnvDsnDoesNotRequireComponentFields(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_DEFAULT_DB_DRIVER, "postgres")
	t.Setenv(KEY_DEFAULT_DB_DATABASE, "")
	t.Setenv(KEY_DEFAULT_DB_DSN, "postgres://user:pass@db.example:5432/noderun?sslmode=require")
	if _, err := NewFromEnv(); err != nil {
		t.Fatalf("NewFromEnv() with complete DSN failed: %v", err)
	}
}

func TestNewFromEnvSQLiteDsnDoesNotRequireDatabase(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_DEFAULT_DB_DATABASE, "")
	t.Setenv(KEY_DEFAULT_DB_DSN, "file::memory:?cache=shared")
	if _, err := NewFromEnv(); err != nil {
		t.Fatalf("NewFromEnv() with sqlite DSN failed: %v", err)
	}
}

func TestConnectionNeatConfigMySQLIPv6AndTimezone(t *testing.T) {
	conn := &databaseConnectionSettings{
		driver:   driverMySQL,
		host:     "::1",
		timezone: "America/New_York",
	}

	neatConfig := connectionNeatConfig(conn)
	if neatConfig.Host != "[::1]" {
		t.Fatalf("Host = %q, want bracketed IPv6 host", neatConfig.Host)
	}
	if neatConfig.Loc != "America/New_York" {
		t.Fatalf("Loc = %q, want configured timezone", neatConfig.Loc)
	}
}

func TestConnectionNeatConfigMySQLDefaultBuildsVerifiedTLSDSN(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_DATA_DIR, t.TempDir())
	t.Setenv(KEY_DEFAULT_DB_DRIVER, driverMySQL)
	t.Setenv(KEY_DEFAULT_DB_HOST, "db.example.com")
	t.Setenv(KEY_DEFAULT_DB_DATABASE, "noderun")
	t.Setenv(KEY_DEFAULT_DB_USERNAME, "noderun")
	t.Setenv(KEY_DEFAULT_DB_PASSWORD, "secret")

	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatalf("NewFromEnv() error = %v", err)
	}
	conn := cfg.GetDatabaseConnectionByName(defaultConnectionName)
	if conn.GetSSLMode() != "verify-full" {
		t.Fatalf("SSL mode = %q, want verify-full", conn.GetSSLMode())
	}

	neatConfig := connectionNeatConfig(conn)
	dsn, err := neatdb.NewConfigBuilder(neatConfig).BuildDSN()
	if err != nil {
		t.Fatalf("BuildDSN() error = %v", err)
	}
	if !strings.Contains(dsn, "tls=true") {
		t.Fatalf("MySQL DSN %q does not require verified TLS", dsn)
	}
}

func TestWhitespaceMySQLSSLModeUsesSecureDefault(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_DATA_DIR, t.TempDir())
	t.Setenv(KEY_DEFAULT_DB_DRIVER, driverMySQL)
	t.Setenv(KEY_DEFAULT_DB_HOST, "db.example.com")
	t.Setenv(KEY_DEFAULT_DB_DATABASE, "noderun")
	t.Setenv(KEY_DEFAULT_DB_USERNAME, "noderun")
	t.Setenv(KEY_DEFAULT_DB_PASSWORD, "secret")
	t.Setenv(KEY_DEFAULT_DB_SSL_MODE, "   ")

	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatalf("NewFromEnv() error = %v", err)
	}
	conn := cfg.GetDatabaseConnectionByName(defaultConnectionName)
	if conn.GetSSLMode() != "verify-full" {
		t.Fatalf("MySQL SSL mode = %q, want verify-full", conn.GetSSLMode())
	}
}

func TestPostgresDefaultSSLModeRemainsRequire(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_DATA_DIR, t.TempDir())
	t.Setenv(KEY_DEFAULT_DB_DRIVER, driverPostgres)
	t.Setenv(KEY_DEFAULT_DB_HOST, "db.example.com")
	t.Setenv(KEY_DEFAULT_DB_DATABASE, "noderun")
	t.Setenv(KEY_DEFAULT_DB_USERNAME, "noderun")
	t.Setenv(KEY_DEFAULT_DB_PASSWORD, "secret")

	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatalf("NewFromEnv() error = %v", err)
	}
	conn := cfg.GetDatabaseConnectionByName(defaultConnectionName)
	if conn.GetSSLMode() != "require" {
		t.Fatalf("PostgreSQL SSL mode = %q, want require", conn.GetSSLMode())
	}
}

func TestWhitespacePostgresSSLModePreservesDriverFallback(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_DATA_DIR, t.TempDir())
	t.Setenv(KEY_DEFAULT_DB_DRIVER, driverPostgres)
	t.Setenv(KEY_DEFAULT_DB_HOST, "db.example.com")
	t.Setenv(KEY_DEFAULT_DB_DATABASE, "noderun")
	t.Setenv(KEY_DEFAULT_DB_USERNAME, "noderun")
	t.Setenv(KEY_DEFAULT_DB_PASSWORD, "secret")
	t.Setenv(KEY_DEFAULT_DB_SSL_MODE, "   ")

	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatalf("NewFromEnv() error = %v", err)
	}
	conn := cfg.GetDatabaseConnectionByName(defaultConnectionName)
	if conn.GetSSLMode() != "" {
		t.Fatalf("PostgreSQL SSL mode = %q, want empty driver fallback", conn.GetSSLMode())
	}
}

func TestInMemoryTursoDisablesConnectionExpiry(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv("NODERUN_DATA_DIR", t.TempDir())
	t.Setenv("DB_DRIVER", "turso")
	t.Setenv("DB_DSN", "file:noderun?mode=memory&cache=shared")
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	conn := cfg.GetDatabaseConnectionByName("default")
	if conn.GetConnMaxLifetimeSeconds() != 0 || conn.GetConnMaxIdleTimeSeconds() != 0 {
		t.Fatalf("in-memory turso expiry = (%d,%d), want zero", conn.GetConnMaxLifetimeSeconds(), conn.GetConnMaxIdleTimeSeconds())
	}
}

func TestRemoteTursoKeepsConnectionExpiry(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv("NODERUN_DATA_DIR", t.TempDir())
	t.Setenv("DB_DRIVER", "turso")
	t.Setenv("DB_DSN", "libsql://example.turso.io?mode=memory")
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	conn := cfg.GetDatabaseConnectionByName("default")
	if conn.GetConnMaxLifetimeSeconds() == 0 || conn.GetConnMaxIdleTimeSeconds() == 0 {
		t.Fatalf("remote turso expiry = (%d,%d), want nonzero", conn.GetConnMaxLifetimeSeconds(), conn.GetConnMaxIdleTimeSeconds())
	}
}

func TestInvalidTablePrefixFailsValidation(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv("NODERUN_DATA_DIR", t.TempDir())
	t.Setenv("DB_DRIVER", "sqlite")
	t.Setenv("DB_DATABASE", ":memory:")
	t.Setenv("DB_PREFIX", "1bad;")
	if _, err := NewFromEnv(); err == nil || !strings.Contains(err.Error(), "DB_PREFIX") {
		t.Fatalf("NewFromEnv error = %v, want DB_PREFIX validation", err)
	}
}

func TestDatabasePasswordPreservesWhitespace(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv("NODERUN_DATA_DIR", t.TempDir())
	t.Setenv(KEY_DEFAULT_DB_DRIVER, "postgres")
	t.Setenv(KEY_DEFAULT_DB_HOST, "localhost")
	t.Setenv(KEY_DEFAULT_DB_PORT, "5432")
	t.Setenv(KEY_DEFAULT_DB_DATABASE, "noderun")
	t.Setenv(KEY_DEFAULT_DB_USERNAME, "noderun")
	t.Setenv(KEY_DEFAULT_DB_PASSWORD, "secret ")
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.GetDatabaseConnectionByName("default").GetPassword(); got != "secret " {
		t.Fatalf("password = %q, want trailing whitespace preserved", got)
	}
}

func TestCLIOverridesUpdateDerivedAppURL(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_DATA_DIR, t.TempDir())
	cfg, err := NewFromEnv(Overrides{Port: "8081"})
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.GetAppUrl(); got != "http://127.0.0.1:8081" {
		t.Fatalf("AppUrl = %q, want CLI port", got)
	}
}

func TestExplicitAppURLWinsOverCLIOverrides(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_DATA_DIR, t.TempDir())
	t.Setenv(KEY_APP_URL, "https://flows.example.com")
	cfg, err := NewFromEnv(Overrides{Port: "8081"})
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.GetAppUrl(); got != "https://flows.example.com" {
		t.Fatalf("AppUrl = %q, want explicit URL", got)
	}
}

func TestEncodedAdminPasswordIsDecoded(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_DATA_DIR, t.TempDir())
	t.Setenv(KEY_ADMIN_PASSWORD, "base64:cGFzc3dvcmQgd2l0aCBzcGFjZSA=")
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.GetAdminPassword(); got != "password with space " {
		t.Fatalf("admin password = %q, want decoded whitespace-preserving value", got)
	}
}

func TestCredentialKeyPreservesRawWhitespace(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_DATA_DIR, t.TempDir())
	raw := "1234567890123456789012345678901 "
	t.Setenv(KEY_CREDENTIALS_KEY, raw)
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.GetCredentialsKey(); got != raw {
		t.Fatalf("credentials key = %q, want raw value", got)
	}
}

func TestCredentialsKeyringLoadsConfiguredJSON(t *testing.T) {
	clearConfigEnv(t)
	t.Setenv(KEY_DATA_DIR, t.TempDir())
	keyring := `{"a1b2c3d4":"hex:00"}`
	t.Setenv(KEY_CREDENTIALS_KEYRING, keyring)
	cfg, err := NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	if got := cfg.GetCredentialsKeyring(); got != keyring {
		t.Fatalf("credentials keyring = %q, want configured JSON", got)
	}
}

func TestEmptyAfterProcessingDataDirIsRejected(t *testing.T) {
	for _, tt := range []struct {
		name  string
		value string
	}{
		{name: "whitespace", value: " "},
		{name: "encoded empty", value: "base64:"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			clearConfigEnv(t)
			t.Setenv(KEY_DATA_DIR, tt.value)
			if _, err := NewFromEnv(); err == nil {
				t.Fatal("NewFromEnv accepted a data directory that is empty after processing")
			}
		})
	}
}

func TestDefaultAppURLPercentEncodesScopedIPv6(t *testing.T) {
	raw := defaultAppURL("fe80::1%eth0", "0", false)
	if !strings.Contains(raw, "%25eth0") {
		t.Fatalf("defaultAppUrl = %q, want percent-encoded zone", raw)
	}
	parsed, err := url.Parse(raw)
	if err != nil {
		t.Fatalf("default scoped IPv6 URL does not parse: %v", err)
	}
	if got := parsed.Hostname(); got != "fe80::1%eth0" {
		t.Fatalf("hostname = %q, want scoped IPv6 address", got)
	}
}
