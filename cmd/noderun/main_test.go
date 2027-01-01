package main

import (
	"bytes"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dracory/noderun/internal/config"
	"golang.org/x/crypto/bcrypt"
)

func TestVersionCommand(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"version"}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, stderr %s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "noderun version 0.31.0") {
		t.Fatalf("unexpected version output %q", stdout.String())
	}
}

func TestHashPasswordCommandReadsPipedPassword(t *testing.T) {
	input, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.WriteString("new-test-password\n"); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = input.Close() }()

	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"hash-password"}, input, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, stderr %s", code, stderr.String())
	}
	hash := bytes.TrimSpace(stdout.Bytes())
	if err := bcrypt.CompareHashAndPassword(hash, []byte("new-test-password")); err != nil {
		t.Fatalf("output is not a bcrypt hash for the password: %v", err)
	}
}

func TestResetPasswordCommandDirectsToHashPassword(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"reset-password"}, nil, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1", code)
	}
	if !strings.Contains(stderr.String(), "hash-password") || !strings.Contains(stderr.String(), "NODERUN_ADMIN_PASSWORD_HASH") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}

func TestMigrateDatabaseCommand(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "created-data-dir")
	dbPath := filepath.Join(dir, "noderun.db")
	t.Setenv(config.KEY_DEFAULT_DB_DRIVER, "sqlite")
	t.Setenv(config.KEY_DEFAULT_DB_DATABASE, dbPath)
	t.Setenv(config.KEY_DEFAULT_DB_DSN, "")

	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"migrate-database", "--data-dir", dir}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, stderr %s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "database migrations completed") {
		t.Fatalf("unexpected stdout %q", stdout.String())
	}
	if _, err := os.Stat(dbPath); err != nil {
		t.Fatalf("migration did not create SQLite database: %v", err)
	}
}

func TestMigrateDatabaseRejectsMalformedEncodedDataDir(t *testing.T) {
	root := t.TempDir()
	oldWd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(root); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chdir(oldWd); err != nil {
			t.Errorf("restore working directory: %v", err)
		}
	})
	t.Setenv(config.KEY_DATA_DIR, "base64:!")
	t.Setenv(config.KEY_DEFAULT_DB_DRIVER, "sqlite")
	t.Setenv(config.KEY_DEFAULT_DB_DATABASE, "")
	t.Setenv(config.KEY_DEFAULT_DB_DSN, "")

	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"migrate-database"}, nil, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("exit code = %d, want 1; stdout %q stderr %q", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "invalid base64 encoding") {
		t.Fatalf("stderr = %q", stderr.String())
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("migration created files for the malformed data directory: %v", entries)
	}
}

func TestUnknownCommandIsUsageError(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"serve"}, nil, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("exit code = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "unknown command") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}

func TestHelpExitsSuccessfully(t *testing.T) {
	for _, args := range [][]string{
		{"hash-password", "--help"},
		{"migrate-database", "--help"},
		{"--port", "8081", "--help"},
	} {
		var stdout, stderr bytes.Buffer
		if code := runCLI(args, nil, &stdout, &stderr); code != 0 {
			t.Fatalf("runCLI(%v) exit = %d, want 0", args, code)
		}
	}
}

func TestProductionServerUsesConfiguredReadTimeout(t *testing.T) {
	t.Setenv(config.KEY_DATA_DIR, t.TempDir())
	t.Setenv(config.KEY_HTTP_READ_TIMEOUT_SECONDS, "90")
	cfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	server := newHTTPServer(cfg, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil)
	if server.ReadTimeout != 90*time.Second {
		t.Fatalf("ReadTimeout = %s, want 90s", server.ReadTimeout)
	}
	if server.ReadHeaderTimeout != 5*time.Second {
		t.Fatalf("ReadHeaderTimeout = %s, want 5s", server.ReadHeaderTimeout)
	}
}

func TestProductionServerCapsHeaderTimeoutAtShortReadTimeout(t *testing.T) {
	t.Setenv(config.KEY_DATA_DIR, t.TempDir())
	t.Setenv(config.KEY_HTTP_READ_TIMEOUT_SECONDS, "1")
	cfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	server := newHTTPServer(cfg, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil)
	if server.ReadTimeout != time.Second {
		t.Fatalf("ReadTimeout = %s, want 1s", server.ReadTimeout)
	}
	if server.ReadHeaderTimeout != time.Second {
		t.Fatalf("ReadHeaderTimeout = %s, want 1s", server.ReadHeaderTimeout)
	}
}

func TestBoundPortUpdatesDerivedURL(t *testing.T) {
	t.Setenv(config.KEY_APP_URL, "")
	t.Setenv(config.KEY_DATA_DIR, t.TempDir())
	cfg, err := config.NewFromEnv(config.Overrides{Port: "0"})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	if err := useBoundPortInDerivedURL(cfg, listener); err != nil {
		t.Fatal(err)
	}
	wantPort := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	if !strings.HasSuffix(cfg.GetAppUrl(), ":"+wantPort) {
		t.Fatalf("AppUrl = %q, want bound port %s", cfg.GetAppUrl(), wantPort)
	}
}

func TestBoundPortPreservesExplicitURL(t *testing.T) {
	t.Setenv(config.KEY_DATA_DIR, t.TempDir())
	t.Setenv(config.KEY_APP_URL, "https://flows.example.com")
	cfg, err := config.NewFromEnv(config.Overrides{Port: "0"})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	if err := useBoundPortInDerivedURL(cfg, listener); err != nil {
		t.Fatal(err)
	}
	if cfg.GetAppUrl() != "https://flows.example.com" {
		t.Fatalf("AppUrl = %q, want explicit URL", cfg.GetAppUrl())
	}
}

func TestBoundPortUpdatesScopedIPv6URL(t *testing.T) {
	cfg := config.New()
	cfg.SetAppPort("0")
	cfg.SetAppUrl("http://[fe80::1%25eth0]:0")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = listener.Close() }()
	if err := useBoundPortInDerivedURL(cfg, listener); err != nil {
		t.Fatal(err)
	}
	parsed, err := url.Parse(cfg.GetAppUrl())
	if err != nil {
		t.Fatalf("derived URL does not parse: %v", err)
	}
	if got := parsed.Hostname(); got != "fe80::1%eth0" {
		t.Fatalf("hostname = %q, want scoped IPv6 address", got)
	}
	wantPort := strconv.Itoa(listener.Addr().(*net.TCPAddr).Port)
	if parsed.Port() != wantPort {
		t.Fatalf("port = %q, want bound port %s", parsed.Port(), wantPort)
	}
}
