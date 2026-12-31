// Package secrets manages locally persisted secret key material.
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

// CredentialKey loads the credential encryption key from dataDir, generating
// and persisting it with owner-only permissions on first use. The environment
// override wins and is never written to disk.
func CredentialKey(dataDir, override string) ([]byte, error) {
	if override != "" {
		return DecodeKey(override)
	}
	if dataDir == "" {
		return nil, errors.New("data directory is empty")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return nil, fmt.Errorf("create data directory: %w", err)
	}
	path := filepath.Join(dataDir, credentialKeyFile)
	if key, err := readKeyFile(path); err == nil {
		return key, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	key := make([]byte, 32)
	if _, err := rand.Read(key); err != nil {
		return nil, fmt.Errorf("generate credential key: %w", err)
	}
	encoded := hex.EncodeToString(key) + "\n"
	if err := publishKeyFile(path, []byte(encoded)); err != nil {
		if !errors.Is(err, os.ErrExist) {
			return nil, err
		}
		loaded, loadErr := readKeyFile(path)
		if loadErr != nil {
			return nil, loadErr
		}
		return loaded, nil
	}
	return key, nil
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

func publishKeyFile(path string, encoded []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".credentials-key-*")
	if err != nil {
		return fmt.Errorf("create temporary credential key: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("secure temporary credential key: %w", err)
	}
	if _, err := tmp.Write(encoded); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("write credential key: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("sync credential key: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close credential key: %w", err)
	}
	if err := os.Link(tmpPath, path); err != nil {
		if errors.Is(err, os.ErrExist) {
			return err
		}
		return fmt.Errorf("publish credential key: %w", err)
	}
	return nil
}
