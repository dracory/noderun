package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dracory/noderun/internal/app"
	"github.com/dracory/noderun/internal/config"
	"github.com/dracory/nodestore"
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

func TestGenerateKeyCommandOutputsDecodableHexKey(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"generate-key"}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, stderr %s", code, stderr.String())
	}
	keyText := strings.TrimSpace(stdout.String())
	if len(keyText) != 64 {
		t.Fatalf("key length = %d, want 64 hex characters", len(keyText))
	}
	key, err := hex.DecodeString(keyText)
	if err != nil {
		t.Fatalf("output is not hex: %v", err)
	}
	if len(key) != 32 {
		t.Fatalf("decoded key length = %d, want 32", len(key))
	}
	var second bytes.Buffer
	if code := runCLI([]string{"generate-key"}, nil, &second, &stderr); code != 0 {
		t.Fatalf("second exit code = %d", code)
	}
	if strings.TrimSpace(second.String()) == keyText {
		t.Fatal("generate-key repeated the same key")
	}
}

func TestConfigurationRequiredHandlerServesOnlyProvisioningInstructions(t *testing.T) {
	key := strings.Repeat("a", 64)
	recorder := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/any/path", nil)
	configurationRequiredHandler(key).ServeHTTP(recorder, req)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", recorder.Code)
	}
	body := recorder.Body.String()
	for _, want := range []string{
		"NodeRun is not configured",
		config.KEY_CREDENTIALS_KEY + "=" + key,
		"never written to disk",
		"unrecoverable",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("configuration page missing %q: %q", want, body)
		}
	}
}

func TestConfigurationRequiredBannerContainsCopyPasteableKeyLine(t *testing.T) {
	key := strings.Repeat("b", 64)
	var output bytes.Buffer
	printConfigurationRequiredBanner(&output, key, "http://127.0.0.1:8080")
	for _, want := range []string{
		"NodeRun is not configured",
		config.KEY_CREDENTIALS_KEY + "=" + key,
		"generated in memory for this boot only",
		"unrecoverable",
	} {
		if !strings.Contains(output.String(), want) {
			t.Fatalf("banner missing %q: %q", want, output.String())
		}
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

func rotationTestKey(seed byte) []byte {
	key := make([]byte, 32)
	for i := range key {
		key[i] = seed + byte(i)
	}
	return key
}

func configureRotationTestEnv(t *testing.T, dataDir, dbPath, credentialsKey string) {
	t.Helper()
	t.Setenv("APP_HOST", "127.0.0.1")
	t.Setenv("APP_PORT", "8080")
	t.Setenv("APP_ENV", "testing")
	t.Setenv("APP_NAME", "NodeRunTest")
	t.Setenv("APP_URL", "http://localhost:8080")
	t.Setenv(config.KEY_DATA_DIR, dataDir)
	t.Setenv(config.KEY_ADMIN_PASSWORD, "")
	t.Setenv(config.KEY_ADMIN_PASSWORD_HASH, "$2a$10$RRomtrADL7RWv6Hb.ZK/FOXqRLy4sH1ju85mvfHUFJcwZ9I.fkRjq")
	t.Setenv(config.KEY_DEFAULT_DB_DRIVER, "sqlite")
	t.Setenv(config.KEY_DEFAULT_DB_DATABASE, dbPath)
	t.Setenv(config.KEY_DEFAULT_DB_DSN, "")
	t.Setenv(config.KEY_CREDENTIALS_KEY, credentialsKey)
	t.Setenv(config.KEY_CREDENTIALS_KEYRING, "")
	t.Setenv(config.KEY_CREDENTIALS_NEW_KEY, "")
}

func pipeRotationKey(t *testing.T, key []byte) *os.File {
	t.Helper()
	input, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.WriteString(hex.EncodeToString(key) + "\n"); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = input.Close() })
	return input
}

func TestRotateCredentialsCommandRotatesAndPrintsOperatorConfig(t *testing.T) {
	dataDir := t.TempDir()
	dbPath := filepath.Join(dataDir, "noderun.db")
	oldKey := rotationTestKey(1)
	newKey := rotationTestKey(101)
	oldHex := hex.EncodeToString(oldKey)
	newHex := hex.EncodeToString(newKey)
	configureRotationTestEnv(t, dataDir, dbPath, oldHex)

	cfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	a, err := app.New(cfg)
	if err != nil {
		t.Fatalf("create initial app: %v", err)
	}
	ctx := context.Background()
	credential := nodestore.NewCredential("wf-rotate", "node-a").SetValue("password", "hunter2")
	if err := a.GetNodeStore().CredentialCreate(ctx, credential); err != nil {
		t.Fatalf("create credential: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatalf("close initial app: %v", err)
	}

	transitionKeyring := fmt.Sprintf(`{"%s":"hex:%s"}`, nodestore.CredentialKeyID(oldKey), oldHex)
	t.Setenv(config.KEY_CREDENTIALS_KEY, newHex)
	t.Setenv(config.KEY_CREDENTIALS_KEYRING, transitionKeyring)
	transitionCfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	transitionApp, err := app.New(transitionCfg)
	if err != nil {
		t.Fatalf("open app with transition keyring: %v", err)
	}
	transitionCredential, err := transitionApp.GetNodeStore().CredentialFindByNode(ctx, "wf-rotate", "node-a")
	if err != nil {
		t.Fatalf("read credential through transition keyring: %v", err)
	}
	if transitionCredential == nil || transitionCredential.GetValue("password") != "hunter2" {
		t.Fatalf("transition keyring did not decrypt old-key credential: %#v", transitionCredential)
	}
	if err := transitionApp.Close(); err != nil {
		t.Fatalf("close transition app: %v", err)
	}
	t.Setenv(config.KEY_CREDENTIALS_KEY, oldHex)
	t.Setenv(config.KEY_CREDENTIALS_KEYRING, "")

	var dryStdout, dryStderr bytes.Buffer
	dryCode := runCLI([]string{"rotate-credentials", "--data-dir", dataDir, "--new-key-stdin", "--dry-run"}, pipeRotationKey(t, newKey), &dryStdout, &dryStderr)
	if dryCode != 0 {
		t.Fatalf("dry-run exit code = %d, stdout %q stderr %q", dryCode, dryStdout.String(), dryStderr.String())
	}
	if !strings.Contains(dryStdout.String(), "dry run") || !strings.Contains(dryStdout.String(), "stale=1") {
		t.Fatalf("unexpected dry-run output %q", dryStdout.String())
	}
	if strings.Contains(dryStdout.String(), config.KEY_CREDENTIALS_KEY+"='") {
		t.Fatal("dry run printed operator secret configuration")
	}

	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"rotate-credentials", "--data-dir", dataDir, "--new-key-stdin"}, pipeRotationKey(t, newKey), &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, stdout %q stderr %q", code, stdout.String(), stderr.String())
	}
	for _, want := range []string{
		"total=1", "stale=1", "resealed=1", "failed=0", "remaining=0",
		fmt.Sprintf("%s='%s'", config.KEY_CREDENTIALS_KEY, newHex),
		fmt.Sprintf("%s='{\"%s\":\"hex:%s\"}'", config.KEY_CREDENTIALS_KEYRING, nodestore.CredentialKeyID(oldKey), oldHex),
	} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("stdout missing %q: %q", want, stdout.String())
		}
	}
	if strings.Contains(stdout.String()+stderr.String(), "hunter2") {
		t.Fatal("command output contains stored credential material")
	}

	t.Setenv(config.KEY_CREDENTIALS_KEY, newHex)
	t.Setenv(config.KEY_CREDENTIALS_KEYRING, "")
	rotatedCfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	rotatedApp, err := app.New(rotatedCfg)
	if err != nil {
		t.Fatalf("open app with rotated key: %v", err)
	}
	defer func() { _ = rotatedApp.Close() }()
	rotatedCredential, err := rotatedApp.GetNodeStore().CredentialFindByNode(ctx, "wf-rotate", "node-a")
	if err != nil {
		t.Fatalf("read rotated credential: %v", err)
	}
	if rotatedCredential == nil || rotatedCredential.GetValue("password") != "hunter2" {
		t.Fatalf("rotated credential did not decrypt: %#v", rotatedCredential)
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

func TestReadNewCredentialKeyRejectsMultipleSources(t *testing.T) {
	var stderr bytes.Buffer
	if _, err := readNewCredentialKey(nil, &stderr, "NEW_KEY", "", true); err == nil || !strings.Contains(err.Error(), "only one") {
		t.Fatalf("error = %v, want mutually exclusive source validation", err)
	}
}

func TestReadNewCredentialKeyReadsNamedEnvironment(t *testing.T) {
	t.Setenv("ROTATION_TEST_NEW_KEY", "key-material")
	var stderr bytes.Buffer
	got, err := readNewCredentialKey(nil, &stderr, "ROTATION_TEST_NEW_KEY", "", false)
	if err != nil {
		t.Fatal(err)
	}
	if got != "key-material" {
		t.Fatalf("key = %q", got)
	}
}

func TestReadNewCredentialKeyFileRequiresOwnerOnlyPermissions(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX permission bits are not meaningful on Windows")
	}
	path := filepath.Join(t.TempDir(), "new-key")
	if err := os.WriteFile(path, []byte("key-material"), 0o644); err != nil {
		t.Fatal(err)
	}
	var stderr bytes.Buffer
	if _, err := readNewCredentialKey(nil, &stderr, "", path, false); err == nil || !strings.Contains(err.Error(), "permissions") {
		t.Fatalf("error = %v, want permission validation", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := readNewCredentialKey(nil, &stderr, "", path, false)
	if err != nil {
		t.Fatal(err)
	}
	if got != "key-material" {
		t.Fatalf("key = %q", got)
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

func TestProductionServerUsesConfiguredWriteTimeout(t *testing.T) {
	t.Setenv(config.KEY_DATA_DIR, t.TempDir())
	t.Setenv(config.KEY_HTTP_WRITE_TIMEOUT_SECONDS, "45")
	cfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	server := newHTTPServer(cfg, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil)
	if server.WriteTimeout != 45*time.Second {
		t.Fatalf("WriteTimeout = %s, want 45s", server.WriteTimeout)
	}
}

func TestProductionServerLeavesWriteTimeoutDisabledByDefault(t *testing.T) {
	t.Setenv(config.KEY_DATA_DIR, t.TempDir())
	cfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatal(err)
	}
	server := newHTTPServer(cfg, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil)
	if server.WriteTimeout != 0 {
		t.Fatalf("WriteTimeout = %s, want disabled", server.WriteTimeout)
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
