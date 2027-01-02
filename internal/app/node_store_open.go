package app

import (
	"errors"
	"fmt"
	"os"

	"github.com/dracory/noderun/internal/config"
	"github.com/dracory/noderun/internal/secrets"

	"github.com/dracory/entitystore"
	"github.com/dracory/nodestore"
)

// OpenNodeStore opens the configured workflow store without constructing the
// workflow engine or admin UI. It is intended for offline maintenance and
// GitOps commands that must not resume deployed workflows or execute nodes.
// The returned close function releases the database handle.
func OpenNodeStore(cfg config.ConfigInterface) (nodestore.StoreInterface, func() error, error) {
	if cfg == nil {
		return nil, nil, errors.New("cfg is nil")
	}
	if err := os.MkdirAll(cfg.GetDataDir(), 0o700); err != nil {
		return nil, nil, fmt.Errorf("create data directory: %w", err)
	}

	credentialKeyring, err := parseCredentialKeyring(cfg)
	if err != nil {
		return nil, nil, err
	}
	neatDB, err := databaseOpen(cfg)
	if err != nil {
		return nil, nil, fmt.Errorf("open database: %w", err)
	}
	closeDB := func() error { return neatDB.Close() }

	db, err := neatDB.DB()
	if err != nil {
		_ = closeDB()
		return nil, nil, fmt.Errorf("database handle: %w", err)
	}
	key, err := secrets.CredentialKey(cfg.GetDataDir(), cfg.GetCredentialsKey())
	if err != nil {
		_ = closeDB()
		return nil, nil, err
	}
	cipher, err := newCredentialCipher(key, credentialKeyring)
	if err != nil {
		_ = closeDB()
		return nil, nil, fmt.Errorf("credential cipher: %w", err)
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
		_ = closeDB()
		return nil, nil, entityStoreError(err)
	}
	nodeStore, err := nodestore.NewStore(nodestore.NewStoreOptions{
		EntityStore:      entityStore,
		DebugEnabled:     cfg.GetAppDebug(),
		CredentialCipher: cipher,
	})
	if err != nil {
		_ = closeDB()
		return nil, nil, fmt.Errorf("node store: %w", err)
	}
	return nodeStore, closeDB, nil
}
