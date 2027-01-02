package app

import (
	"errors"
	"fmt"

	"github.com/dracory/noderun/internal/config"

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
	credentialKeyring, err := parseCredentialKeyring(cfg)
	if err != nil {
		return nil, nil, err
	}
	credentialKey, err := ResolveCredentialKey(cfg)
	if err != nil {
		return nil, nil, err
	}
	if credentialKey.ConfigurationRequired {
		return nil, nil, fmt.Errorf("%s is required for offline workflow access; run `noderun generate-key`, configure it, and retry", config.KEY_CREDENTIALS_KEY)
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
	cipher, err := newCredentialCipher(credentialKey.Key, credentialKeyring)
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
