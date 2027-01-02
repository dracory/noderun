package app

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"

	"github.com/dracory/noderun/internal/config"
	"github.com/dracory/noderun/internal/secrets"

	"github.com/dracory/entitystore"
	"github.com/dracory/nodestore"
)

// ErrCredentialConfigurationRequired marks the local/development startup
// state where no credential key is configured. The server uses it to serve
// provisioning instructions instead of initializing the workflow app.
var ErrCredentialConfigurationRequired = errors.New("credential key configuration required")

// CredentialKeyResolution carries credential key material and provenance
// metadata; treat it as secret. Key is intentionally empty when
// ConfigurationRequired is true: a per-boot generated key must never encrypt
// application data.
type CredentialKeyResolution struct {
	Key                   []byte
	Source                secrets.CredentialKeySource
	LegacyPath            string
	ConfigurationRequired bool
}

// ResolveCredentialKey applies the credential-key custody policy before any
// database or filesystem initialization. Explicit environment configuration
// wins; an existing legacy credentials.key is honored during the deprecation
// window; otherwise non-local environments fail closed while local and
// development may serve configuration instructions.
func ResolveCredentialKey(cfg config.ConfigInterface) (*CredentialKeyResolution, error) {
	if cfg == nil {
		return nil, errors.New("cfg is nil")
	}
	loaded, err := secrets.LoadCredentialKey(cfg.GetDataDir(), cfg.GetCredentialsKey())
	if err == nil {
		return &CredentialKeyResolution{Key: loaded.Key, Source: loaded.Source, LegacyPath: loaded.Path}, nil
	}
	if !errors.Is(err, secrets.ErrCredentialKeyNotConfigured) {
		return nil, err
	}
	if cfg.IsEnvLocal() || cfg.IsEnvDevelopment() {
		return &CredentialKeyResolution{ConfigurationRequired: true}, nil
	}
	return nil, fmt.Errorf("%s is required when APP_ENV is %s and no legacy credentials.key exists; run `noderun generate-key`, set %s to the generated value, and restart (losing this key makes stored credentials unrecoverable)", config.KEY_CREDENTIALS_KEY, cfg.GetAppEnv(), config.KEY_CREDENTIALS_KEY)
}

// CredentialRotationResult reports a key rotation run. Key IDs are non-secret
// fingerprints and stats contain counts only. RetiredKeyringValue is secret
// configuration material and must only be exposed through the intentional
// operator-facing rotation output.
type CredentialRotationResult struct {
	Stats                *nodestore.CredentialRotateStats
	CurrentKeyID         string
	RetiredKeyID         string
	RetiredKeyringValue  string
	RetiredKeyLegacyPath string
}

func parseCredentialKeyring(cfg config.ConfigInterface) (map[string][]byte, error) {
	ring, err := nodestore.ParseCredentialKeyring(cfg.GetCredentialsKeyring())
	if err != nil {
		return nil, fmt.Errorf("%s: %w", config.KEY_CREDENTIALS_KEYRING, err)
	}
	return ring, nil
}

func newCredentialCipher(key []byte, ring map[string][]byte) (nodestore.CredentialCipher, error) {
	if len(ring) == 0 {
		return nodestore.NewAESCredentialCipher(key)
	}
	return nodestore.NewKeyringCredentialCipher(key, ring)
}

func credentialTablePrefix(cfg config.ConfigInterface) string {
	if conn := cfg.GetDatabaseConnectionByName(cfg.GetDatabaseDefaultConnection()); conn != nil {
		return conn.GetPrefix()
	}
	return ""
}

// RotateCredentials re-seals stored credentials under newKey. It is an
// offline maintenance operation: callers must stop the NodeRun server first.
// The configured retired keyring is honored and the current key is added to
// the transition ring so rows sealed under either key remain readable during
// the rewrite.
func RotateCredentials(ctx context.Context, cfg config.ConfigInterface, newKey []byte, apply bool) (*CredentialRotationResult, error) {
	if cfg == nil {
		return nil, errors.New("cfg is nil")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if len(newKey) != 32 {
		return nil, fmt.Errorf("new credential key must be 32 bytes, got %d", len(newKey))
	}

	ring, err := parseCredentialKeyring(cfg)
	if err != nil {
		return nil, err
	}
	loadedKey, err := secrets.LoadCredentialKey(cfg.GetDataDir(), cfg.GetCredentialsKey())
	if err != nil {
		if errors.Is(err, secrets.ErrCredentialKeyNotConfigured) {
			return nil, fmt.Errorf("%s is required for credential rotation; run `noderun generate-key` and configure it before rotating credentials", config.KEY_CREDENTIALS_KEY)
		}
		return nil, err
	}
	currentKey := loadedKey.Key
	neatDB, err := databaseOpen(cfg)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	defer func() { _ = neatDB.Close() }()
	db, err := neatDB.DB()
	if err != nil {
		return nil, fmt.Errorf("database handle: %w", err)
	}

	if bytes.Equal(currentKey, newKey) {
		return nil, errors.New("new credential key matches the current key")
	}

	currentKeyID := nodestore.CredentialKeyID(currentKey)
	transitionRing := make(map[string][]byte, len(ring)+1)
	for keyID, key := range ring {
		cp := make([]byte, len(key))
		copy(cp, key)
		transitionRing[keyID] = cp
	}
	if existing, ok := transitionRing[currentKeyID]; ok {
		if !bytes.Equal(existing, currentKey) {
			return nil, fmt.Errorf("%s entry %q does not match the current credential key", config.KEY_CREDENTIALS_KEYRING, currentKeyID)
		}
	} else {
		cp := make([]byte, len(currentKey))
		copy(cp, currentKey)
		transitionRing[currentKeyID] = cp
	}

	cipher, err := nodestore.NewKeyringCredentialCipher(newKey, transitionRing)
	if err != nil {
		return nil, fmt.Errorf("rotation credential cipher: %w", err)
	}
	tablePrefix := credentialTablePrefix(cfg)
	entityStore, err := entitystore.NewStore(entitystore.NewStoreOptions{
		DB:                 db,
		EntityTableName:    tablePrefix + "entity",
		AttributeTableName: tablePrefix + "attribute",
		AutomigrateEnabled: true,
		DebugEnabled:       cfg.GetAppDebug(),
	})
	if err != nil {
		return nil, entityStoreError(err)
	}
	nodeStore, err := nodestore.NewStore(nodestore.NewStoreOptions{
		EntityStore:      entityStore,
		DebugEnabled:     cfg.GetAppDebug(),
		CredentialCipher: cipher,
	})
	if err != nil {
		return nil, fmt.Errorf("node store: %w", err)
	}

	stats, rotateErr := nodeStore.CredentialRotateKeys(ctx, apply)
	result := &CredentialRotationResult{
		Stats:                stats,
		CurrentKeyID:         nodestore.CredentialKeyID(newKey),
		RetiredKeyID:         currentKeyID,
		RetiredKeyringValue:  "hex:" + hex.EncodeToString(currentKey),
		RetiredKeyLegacyPath: loadedKey.Path,
	}
	if rotateErr != nil {
		return result, fmt.Errorf("rotate credentials: %w", rotateErr)
	}
	return result, nil
}
