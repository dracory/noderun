package secrets

import (
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func testRawKey(seed byte) []byte {
	raw := make([]byte, 32)
	for i := range raw {
		raw[i] = seed + byte(i)
	}
	return raw
}

func TestLoadCredentialKeyPrefersConfiguredOverride(t *testing.T) {
	missingDir := filepath.Join(t.TempDir(), "missing")
	raw := testRawKey(1)
	loaded, err := LoadCredentialKey(missingDir, hex.EncodeToString(raw))
	if err != nil {
		t.Fatalf("LoadCredentialKey failed: %v", err)
	}
	if loaded.Source != CredentialKeySourceConfigured {
		t.Fatalf("source = %q", loaded.Source)
	}
	if hex.EncodeToString(loaded.Key) != hex.EncodeToString(raw) {
		t.Fatal("configured key was not decoded")
	}
	if _, err := os.Stat(missingDir); !os.IsNotExist(err) {
		t.Fatalf("configured key created data directory: %v", err)
	}
}

func TestLoadCredentialKeyReadsLegacyFileWithoutCreatingAnything(t *testing.T) {
	dir := t.TempDir()
	raw := testRawKey(7)
	path := filepath.Join(dir, credentialKeyFile)
	if err := os.WriteFile(path, []byte(hex.EncodeToString(raw)+"\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadCredentialKey(dir, "")
	if err != nil {
		t.Fatalf("LoadCredentialKey failed: %v", err)
	}
	if loaded.Source != CredentialKeySourceLegacyFile || loaded.Path != path {
		t.Fatalf("legacy provenance = source %q path %q", loaded.Source, loaded.Path)
	}
	if hex.EncodeToString(loaded.Key) != hex.EncodeToString(raw) {
		t.Fatal("legacy key changed while loading")
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("key permissions = %o, want 600", info.Mode().Perm())
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("legacy load created extra files: %v", entries)
	}
}

func TestLoadCredentialKeyMissingIsExplicitAndDoesNotCreateDataDir(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "missing")
	_, err := LoadCredentialKey(dir, "")
	if !errors.Is(err, ErrCredentialKeyNotConfigured) {
		t.Fatalf("error = %v, want ErrCredentialKeyNotConfigured", err)
	}
	if _, statErr := os.Stat(dir); !os.IsNotExist(statErr) {
		t.Fatalf("missing key created data directory: %v", statErr)
	}
}

func TestGenerateKeyHexProducesDecodableUniqueKeys(t *testing.T) {
	first, err := GenerateKeyHex()
	if err != nil {
		t.Fatal(err)
	}
	second, err := GenerateKeyHex()
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatal("generated keys are not unique")
	}
	if len(first) != 64 {
		t.Fatalf("hex key length = %d, want 64", len(first))
	}
	key, err := DecodeKey(first)
	if err != nil {
		t.Fatal(err)
	}
	if len(key) != 32 {
		t.Fatalf("decoded key length = %d, want 32", len(key))
	}
}

func TestDecodeKeyAcceptsHexBase64AndRaw(t *testing.T) {
	raw := make([]byte, 32)
	for i := range raw {
		raw[i] = byte(i)
	}
	for name, encoded := range map[string]string{
		"hex":    hex.EncodeToString(raw),
		"base64": "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=",
		"raw":    string(raw),
	} {
		got, err := DecodeKey(encoded)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if hex.EncodeToString(got) != hex.EncodeToString(raw) {
			t.Fatalf("%s decoded wrong key", name)
		}
	}
}

func TestDecodeKeyRejectsWrongSize(t *testing.T) {
	if _, err := DecodeKey("short"); err == nil {
		t.Fatal("expected wrong-size key to fail")
	}
}

func TestDecodeKeyAcceptsRawKeyEndingInWhitespace(t *testing.T) {
	raw := strings.Repeat("a", 31) + " "
	key, err := DecodeKey(raw)
	if err != nil {
		t.Fatal(err)
	}
	if string(key) != raw {
		t.Fatalf("raw key changed: %q", key)
	}
}
