// Package secrets manages credential key material.
package secrets

import (
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const credentialKeyFile = "credentials.key"

// ErrCredentialKeyNotConfigured reports that neither an explicit credential
// key nor a legacy credentials.key file is available.
var ErrCredentialKeyNotConfigured = errors.New("credential key is not configured")

// CredentialKeySource identifies where credential key material came from.
type CredentialKeySource string

const (
	CredentialKeySourceConfigured CredentialKeySource = "configured"
	CredentialKeySourceLegacyFile CredentialKeySource = "legacy-file"
)

// LoadedCredentialKey carries credential key material plus non-secret
// provenance metadata used for migration warnings.
type LoadedCredentialKey struct {
	Key    []byte
	Source CredentialKeySource
	Path   string
}

// DecodeKey decodes a 32-byte key supplied as hex, base64, or raw bytes.
func DecodeKey(value string) ([]byte, error) {
	if value == "" {
		return nil, errors.New("credential key is empty")
	}
	trimmed := strings.TrimSpace(value)
	if decoded, err := hex.DecodeString(trimmed); err == nil && len(decoded) == 32 {
		return decoded, nil
	}
	if decoded, err := base64.StdEncoding.DecodeString(trimmed); err == nil && len(decoded) == 32 {
		return decoded, nil
	}
	if len(value) == 32 {
		return []byte(value), nil
	}
	return nil, errors.New("credential key must decode to exactly 32 bytes (hex, base64, or raw)")
}

// GenerateKey creates a new random 32-byte credential key. Callers decide
// where custody of the key lives; this package never persists it.
func GenerateKey() ([]byte, error) {
	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("generate credential key: %w", err)
	}
	return key, nil
}

// GenerateKeyHex creates a new random credential key encoded for operator
// configuration.
func GenerateKeyHex() (string, error) {
	key, err := GenerateKey()
	if err != nil {
		return "", err
	}
	return hex.EncodeToString(key), nil
}

// LoadCredentialKey resolves explicitly configured key material first, then
// falls back to an existing legacy credentials.key file. It never creates the
// data directory, generates a key, or writes key material to disk.
func LoadCredentialKey(dataDir, override string) (*LoadedCredentialKey, error) {
	if override != "" {
		key, err := DecodeKey(override)
		if err != nil {
			return nil, fmt.Errorf("configured credential key: %w", err)
		}
		return &LoadedCredentialKey{Key: key, Source: CredentialKeySourceConfigured}, nil
	}
	if dataDir == "" {
		return nil, errors.New("data directory is empty")
	}
	path := filepath.Join(dataDir, credentialKeyFile)
	key, err := readKeyFile(path)
	if err == nil {
		return &LoadedCredentialKey{Key: key, Source: CredentialKeySourceLegacyFile, Path: path}, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrCredentialKeyNotConfigured
	}
	return nil, err
}

func readKeyFile(path string) ([]byte, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read credential key: %w", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		return nil, fmt.Errorf("secure credential key permissions: %w", err)
	}
	key, err := DecodeKey(string(raw))
	if err != nil {
		return nil, fmt.Errorf("read credential key: %w", err)
	}
	return key, nil
}
