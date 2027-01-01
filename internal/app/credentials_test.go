package app

import (
	"encoding/hex"
	"io"
	"os"
	"strings"
	"testing"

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
