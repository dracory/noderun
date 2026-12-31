package secrets

import (
	"encoding/hex"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

func TestCredentialKeyGeneratesAndReusesOwnerOnlyKey(t *testing.T) {
	dir := t.TempDir()
	first, err := CredentialKey(dir, "")
	if err != nil {
		t.Fatalf("CredentialKey failed: %v", err)
	}
	second, err := CredentialKey(dir, "")
	if err != nil {
		t.Fatalf("CredentialKey reload failed: %v", err)
	}
	if hex.EncodeToString(first) != hex.EncodeToString(second) {
		t.Fatal("generated key was not reused")
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(filepath.Join(dir, credentialKeyFile))
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("key permissions = %o, want 600", info.Mode().Perm())
		}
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

func TestConcurrentCredentialKeyCreationReusesSingleKey(t *testing.T) {
	dir := t.TempDir()
	keys := make(chan []byte, 8)
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		go func() {
			key, err := CredentialKey(dir, "")
			if err != nil {
				errs <- err
				return
			}
			keys <- key
		}()
	}
	var first []byte
	for i := 0; i < 8; i++ {
		select {
		case err := <-errs:
			t.Fatalf("CredentialKey failed: %v", err)
		case key := <-keys:
			if first == nil {
				first = key
				continue
			}
			if hex.EncodeToString(first) != hex.EncodeToString(key) {
				t.Fatal("concurrent creation produced different keys")
			}
		}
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
