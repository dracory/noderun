package main

import (
	"bytes"
	"encoding/base64"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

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

func TestResetPasswordCommandReadsPipedPassword(t *testing.T) {
	dir := t.TempDir()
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
	code := runCLI([]string{"reset-password", "--data-dir", dir}, input, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, stderr %s", code, stderr.String())
	}
	raw, err := os.ReadFile(filepath.Join(dir, "admin-password"))
	if err != nil {
		t.Fatal(err)
	}
	if err := bcrypt.CompareHashAndPassword(bytes.TrimSpace(raw), []byte("new-test-password")); err != nil {
		t.Fatalf("stored hash does not match password: %v", err)
	}
	if !strings.Contains(stdout.String(), "restart NodeRun") {
		t.Fatalf("unexpected stdout %q", stdout.String())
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

func TestResetPasswordRejectsEnvironmentHashOverride(t *testing.T) {
	hash, err := bcrypt.GenerateFromPassword([]byte("old-password"), bcrypt.DefaultCost)
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("NODERUN_ADMIN_PASSWORD_HASH", string(hash))
	input, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	_, _ = writer.WriteString("new-test-password\n")
	_ = writer.Close()
	defer func() { _ = input.Close() }()
	dir := t.TempDir()
	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"reset-password", "--data-dir", dir}, input, &stdout, &stderr)
	if code == 0 {
		t.Fatal("reset-password succeeded despite environment hash override")
	}
	if !strings.Contains(stderr.String(), "NODERUN_ADMIN_PASSWORD_HASH") {
		t.Fatalf("stderr = %q", stderr.String())
	}
	if _, err := os.Stat(filepath.Join(dir, "admin-password")); !os.IsNotExist(err) {
		t.Fatalf("password file should not be written, stat error %v", err)
	}
}

func TestResolveDataDirDecodesEnvironmentValue(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "node run data")
	encoded := base64.URLEncoding.EncodeToString([]byte(dir))
	t.Setenv("NODERUN_DATA_DIR", "base64:"+encoded)
	if got := resolveDataDir(""); got != dir {
		t.Fatalf("resolveDataDir() = %q, want %q", got, dir)
	}
}

func TestHelpExitsSuccessfully(t *testing.T) {
	for _, args := range [][]string{
		{"reset-password", "--help"},
		{"migrate-database", "--help"},
		{"--port", "8081", "--help"},
	} {
		var stdout, stderr bytes.Buffer
		if code := runCLI(args, nil, &stdout, &stderr); code != 0 {
			t.Fatalf("runCLI(%v) exit = %d, want 0", args, code)
		}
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

func TestResetPasswordRejectsEmptyConfiguredDataDir(t *testing.T) {
	for _, tt := range []struct {
		name  string
		value string
	}{
		{name: "whitespace", value: " "},
		{name: "encoded empty", value: "base64:"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("XDG_DATA_HOME", t.TempDir())
			t.Setenv(config.KEY_DATA_DIR, tt.value)
			input, writer, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			_, _ = writer.WriteString("new-test-password\n")
			_ = writer.Close()
			defer func() { _ = input.Close() }()

			var stdout, stderr bytes.Buffer
			code := runCLI([]string{"reset-password"}, input, &stdout, &stderr)
			if code == 0 {
				t.Fatal("reset-password succeeded with an empty configured data directory")
			}
			if !strings.Contains(stderr.String(), "data directory is empty") {
				t.Fatalf("stderr = %q, want empty data directory error", stderr.String())
			}
			if _, err := os.Stat(filepath.Join(config.DefaultDataDir(), "admin-password")); !os.IsNotExist(err) {
				t.Fatalf("default installation password was modified or created: %v", err)
			}
		})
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
