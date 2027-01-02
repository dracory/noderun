package app

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dracory/noderun/internal/config"
	"github.com/dracory/nodestore"
)

func testKey(seed byte) []byte {
	key := make([]byte, 32)
	for i := range key {
		key[i] = seed + byte(i)
	}
	return key
}

func newCredentialPolicyConfig(t *testing.T, appEnv, dataDir, credentialsKey string) config.ConfigInterface {
	t.Helper()
	return newCredentialPolicyConfigWithDatabase(t, appEnv, dataDir, credentialsKey, fmt.Sprintf("file:credential_policy_%d?mode=memory&cache=shared", time.Now().UnixNano()))
}

func newCredentialPolicyConfigWithDatabase(t *testing.T, appEnv, dataDir, credentialsKey, database string) config.ConfigInterface {
	t.Helper()
	t.Setenv("APP_HOST", "127.0.0.1")
	t.Setenv("APP_PORT", "8080")
	t.Setenv("APP_ENV", appEnv)
	t.Setenv("APP_NAME", "NodeRunTest")
	t.Setenv("APP_URL", "http://localhost:8080")
	t.Setenv("NODERUN_DATA_DIR", dataDir)
	t.Setenv("NODERUN_ADMIN_PASSWORD", "")
	t.Setenv("NODERUN_ADMIN_PASSWORD_HASH", "$2a$10$RRomtrADL7RWv6Hb.ZK/FOXqRLy4sH1ju85mvfHUFJcwZ9I.fkRjq")
	t.Setenv("NODERUN_CREDENTIALS_KEY", credentialsKey)
	t.Setenv("NODERUN_CREDENTIALS_KEYRING", "")
	t.Setenv("DB_DRIVER", "sqlite")
	t.Setenv("DB_DATABASE", database)
	t.Setenv("DB_DSN", "")
	cfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatalf("config.NewFromEnv failed: %v", err)
	}
	return cfg
}

func TestResolveCredentialKeyFailsClosedOutsideLocalEnvironments(t *testing.T) {
	for _, appEnv := range []string{"production", "staging", "testing"} {
		t.Run(appEnv, func(t *testing.T) {
			dataDir := filepath.Join(t.TempDir(), "missing-data-dir")
			cfg := newCredentialPolicyConfig(t, appEnv, dataDir, "")
			resolution, err := ResolveCredentialKey(cfg)
			if err == nil {
				t.Fatal("expected missing credential key to fail closed")
			}
			if resolution != nil {
				t.Fatalf("resolution = %#v, want nil", resolution)
			}
			for _, want := range []string{config.KEY_CREDENTIALS_KEY, "generate-key", "unrecoverable"} {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error missing %q: %v", want, err)
				}
			}
			if _, statErr := os.Stat(dataDir); !os.IsNotExist(statErr) {
				t.Fatalf("failed-closed resolution created data directory: %v", statErr)
			}
		})
	}
}

func TestResolveCredentialKeyAllowsConfigurationRequiredModeInLocalEnvironments(t *testing.T) {
	for _, appEnv := range []string{"local", "development"} {
		t.Run(appEnv, func(t *testing.T) {
			dataDir := filepath.Join(t.TempDir(), "missing-data-dir")
			cfg := newCredentialPolicyConfig(t, appEnv, dataDir, "")
			resolution, err := ResolveCredentialKey(cfg)
			if err != nil {
				t.Fatalf("ResolveCredentialKey failed: %v", err)
			}
			if resolution == nil || !resolution.ConfigurationRequired {
				t.Fatalf("resolution = %#v, want configuration-required", resolution)
			}
			if len(resolution.Key) != 0 {
				t.Fatal("configuration-required resolution unexpectedly contains key material")
			}
			if _, statErr := os.Stat(dataDir); !os.IsNotExist(statErr) {
				t.Fatalf("configuration-required resolution created data directory: %v", statErr)
			}
		})
	}
}

func TestNewReturnsConfigurationRequiredWithoutCreatingDataDir(t *testing.T) {
	dataDir := filepath.Join(t.TempDir(), "missing-data-dir")
	cfg := newCredentialPolicyConfig(t, "local", dataDir, "")
	_, err := New(cfg)
	if !errors.Is(err, ErrCredentialConfigurationRequired) {
		t.Fatalf("app.New error = %v, want ErrCredentialConfigurationRequired", err)
	}
	if _, statErr := os.Stat(dataDir); !os.IsNotExist(statErr) {
		t.Fatalf("configuration-required app.New created data directory: %v", statErr)
	}
}

func TestNewBootsWithLegacyCredentialKeyFile(t *testing.T) {
	dataDir := t.TempDir()
	key := testKey(42)
	keyPath := filepath.Join(dataDir, "credentials.key")
	if err := os.WriteFile(keyPath, []byte(hex.EncodeToString(key)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := newCredentialPolicyConfig(t, "production", dataDir, "")
	a, err := New(cfg)
	if err != nil {
		t.Fatalf("app.New with legacy key file failed: %v", err)
	}
	defer func() { _ = a.Close() }()
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "credentials.key" {
		t.Fatalf("legacy boot created unexpected data-dir entries: %v", entries)
	}
}

func TestRotateCredentialsReadsLegacyCredentialKeyFile(t *testing.T) {
	dataDir := t.TempDir()
	oldKey := testKey(42)
	keyPath := filepath.Join(dataDir, "credentials.key")
	if err := os.WriteFile(keyPath, []byte(hex.EncodeToString(oldKey)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(dataDir, "noderun.db")
	cfg := newCredentialPolicyConfigWithDatabase(t, "production", dataDir, "", dbPath)

	a, err := New(cfg)
	if err != nil {
		t.Fatalf("app.New with legacy key file failed: %v", err)
	}
	ctx := context.Background()
	credential := nodestore.NewCredential("wf-legacy-rotate", "node-a").SetValue("password", "hunter2")
	if err := a.GetNodeStore().CredentialCreate(ctx, credential); err != nil {
		t.Fatalf("create credential: %v", err)
	}
	if err := a.Close(); err != nil {
		t.Fatalf("close app: %v", err)
	}

	newKey := testKey(142)
	result, err := RotateCredentials(ctx, cfg, newKey, true)
	if err != nil {
		t.Fatalf("RotateCredentials with legacy key file failed: %v", err)
	}
	if result == nil || result.Stats == nil {
		t.Fatal("rotation returned no statistics")
	}
	if result.Stats.Total != 1 || result.Stats.Stale != 1 || result.Stats.Resealed != 1 || result.Stats.Failed != 0 {
		t.Fatalf("unexpected rotation stats: %#v", result.Stats)
	}
	if result.RetiredKeyLegacyPath != keyPath {
		t.Fatalf("legacy key path = %q, want %q", result.RetiredKeyLegacyPath, keyPath)
	}
}

func TestNewRejectsMalformedCredentialsKeyringBeforeOpeningStore(t *testing.T) {
	t.Setenv(config.KEY_CREDENTIALS_KEYRING, `{not json`)
	cfg := newTestConfig(t)
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), config.KEY_CREDENTIALS_KEYRING) {
		t.Fatalf("app.New error = %v, want keyring validation", err)
	}
}

func TestNewRejectsCredentialsKeyringKeyIDMismatch(t *testing.T) {
	key := testKey(1)
	keyID := nodestore.CredentialKeyID(key)
	wrongID := "0" + keyID[1:]
	if wrongID == keyID {
		wrongID = "1" + keyID[1:]
	}
	t.Setenv(config.KEY_CREDENTIALS_KEYRING, `{"`+wrongID+`":"hex:`+hex.EncodeToString(key)+`"}`)
	cfg := newTestConfig(t)
	if _, err := New(cfg); err == nil || !strings.Contains(err.Error(), "does not match") {
		t.Fatalf("app.New error = %v, want keyid mismatch validation", err)
	}
}

func TestBootLogsCredentialAutoResealCounts(t *testing.T) {
	cfg := newTestConfig(t)
	originalStdout := os.Stdout
	reader, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = writer
	a, newErr := New(cfg)
	_ = writer.Close()
	os.Stdout = originalStdout
	output, readErr := io.ReadAll(reader)
	_ = reader.Close()
	if readErr != nil {
		t.Fatal(readErr)
	}
	if newErr != nil {
		t.Fatalf("app.New returned error: %v", newErr)
	}
	defer func() { _ = a.Close() }()
	logs := string(output)
	for _, want := range []string{"credential auto-reseal scan complete", "total=0", "plaintext=0", "resealed=0"} {
		if !strings.Contains(logs, want) {
			t.Fatalf("boot log missing %q: %q", want, logs)
		}
	}
}

func TestKeyringCipherDecryptsRowsSealedUnderRetiredKey(t *testing.T) {
	oldKey := testKey(1)
	newKey := testKey(101)
	oldKeyID := nodestore.CredentialKeyID(oldKey)
	t.Setenv(config.KEY_CREDENTIALS_KEYRING, `{"`+oldKeyID+`":"hex:`+hex.EncodeToString(oldKey)+`"}`)
	cfg := newTestConfig(t)

	ring, err := parseCredentialKeyring(cfg)
	if err != nil {
		t.Fatalf("parse keyring: %v", err)
	}
	cipher, err := newCredentialCipher(newKey, ring)
	if err != nil {
		t.Fatalf("build keyring cipher: %v", err)
	}
	oldCipher, err := nodestore.NewAESCredentialCipher(oldKey)
	if err != nil {
		t.Fatal(err)
	}
	sealed, err := oldCipher.Encrypt([]byte(`{"token":"secret"}`))
	if err != nil {
		t.Fatal(err)
	}
	plaintext, err := cipher.Decrypt(sealed)
	if err != nil {
		t.Fatalf("keyring cipher did not decrypt retired-key value: %v", err)
	}
	if string(plaintext) != `{"token":"secret"}` {
		t.Fatalf("plaintext = %q", plaintext)
	}
}
