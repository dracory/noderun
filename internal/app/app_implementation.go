package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"github.com/dracory/noderun/internal/auth"
	"github.com/dracory/noderun/internal/config"
	"github.com/dracory/noderun/internal/secrets"

	"github.com/dracory/entitystore"
	neatdatabase "github.com/dracory/neat/database"
	"github.com/dracory/nodeadmin"
	"github.com/dracory/noderunner"
	"github.com/dracory/nodestore"
)

type appImplementation struct {
	cfg config.ConfigInterface

	neatDB *neatdatabase.Database
	db     *sql.DB

	nodeStore   nodestore.StoreInterface
	engine      *noderunner.WorkflowEngine
	admin       nodeadmin.Interface
	authManager *auth.Manager

	logger           *slog.Logger
	workflowsStopped bool
}

var _ AppInterface = (*appImplementation)(nil)

// New constructs the application and wires the database, workflow store,
// execution engine, and admin UI together.
func New(cfg config.ConfigInterface) (AppInterface, error) {
	if cfg == nil {
		return nil, errors.New("cfg is nil")
	}
	if err := os.MkdirAll(cfg.GetDataDir(), 0o700); err != nil {
		return nil, fmt.Errorf("create data directory: %w", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	neatDB, err := databaseOpen(cfg)
	if err != nil {
		return nil, fmt.Errorf("open database: %w", err)
	}
	db, err := neatDB.DB()
	if err != nil {
		_ = neatDB.Close()
		return nil, fmt.Errorf("database handle: %w", err)
	}

	key, err := secrets.CredentialKey(cfg.GetDataDir(), cfg.GetCredentialsKey())
	if err != nil {
		_ = neatDB.Close()
		return nil, err
	}
	cipher, err := nodestore.NewAESCredentialCipher(key)
	if err != nil {
		_ = neatDB.Close()
		return nil, fmt.Errorf("credential cipher: %w", err)
	}

	tablePrefix := ""
	if conn := cfg.GetDatabaseConnectionByName(cfg.GetDatabaseDefaultConnection()); conn != nil {
		tablePrefix = conn.GetPrefix()
	}

	entityStore, err := entitystore.NewStore(entitystore.NewStoreOptions{
		DB:                 db,
		EntityTableName:    tablePrefix + "entity",
		AttributeTableName: tablePrefix + "attribute",
		AutomigrateEnabled: true,
		DebugEnabled:       cfg.GetAppDebug(),
	})
	if err != nil {
		_ = neatDB.Close()
		return nil, fmt.Errorf("entity store: %w", err)
	}
	nodeStore, err := nodestore.NewStore(nodestore.NewStoreOptions{
		EntityStore:          entityStore,
		DebugEnabled:         cfg.GetAppDebug(),
		CredentialCipher:     cipher,
		CredentialAutoReseal: true,
	})
	if err != nil {
		_ = neatDB.Close()
		return nil, fmt.Errorf("node store: %w", err)
	}

	authManager, err := auth.NewManager(auth.Options{
		DataDir:         cfg.GetDataDir(),
		PasswordHash:    cfg.GetAdminPasswordHash(),
		InitialPassword: cfg.GetAdminPassword(),
		SecureCookies:   strings.HasPrefix(strings.ToLower(strings.TrimSpace(cfg.GetAppUrl())), "https://"),
		TrustProxy:      cfg.GetTrustProxy(),
		CookieName:      auth.SessionCookieName(cfg.GetAppUrl()),
	})
	if err != nil {
		_ = neatDB.Close()
		return nil, err
	}
	if !authManager.PasswordConfigured() && !auth.IsLoopbackHost(cfg.GetAppHost()) {
		_ = neatDB.Close()
		return nil, fmt.Errorf("refusing to listen on non-loopback host %q before an admin password is set; set NODERUN_ADMIN_PASSWORD, NODERUN_ADMIN_PASSWORD_HASH, or run noderun reset-password", cfg.GetAppHost())
	}
	if !authManager.PasswordConfigured() {
		logger.Info("admin setup required", "setup_path", auth.SetupPath, "setup_token_file", authManager.SetupTokenPath())
	}

	engine := noderunner.NewWorkflowEngine()
	engine.RunnerVersion = config.Version
	admin, err := nodeadmin.New(nodeadmin.Options{
		Store:            nodeStore,
		Engine:           engine,
		AdminHomeURL:     "/",
		NodeAdminURL:     "/",
		EndpointBasePath: "/",
		IsAccessAllowed:  authManager.IsAuthenticated,
		OnUnauthorized:   authManager.Unauthorized,
		GetAuthUserID:    authManager.AuthUserID,
	})
	if err != nil {
		_ = neatDB.Close()
		return nil, fmt.Errorf("node admin: %w", err)
	}

	a := &appImplementation{
		cfg:         cfg,
		neatDB:      neatDB,
		db:          db,
		nodeStore:   nodeStore,
		engine:      engine,
		admin:       admin,
		authManager: authManager,
		logger:      logger,
	}
	return a, nil
}

// Close stops workflow execution and closes the database. It is idempotent.
func (r *appImplementation) Close() error {
	if r == nil {
		return nil
	}
	var errs []error
	if !r.workflowsStopped {
		if err := r.ShutdownWorkflows(context.Background()); err != nil {
			errs = append(errs, err)
		}
	}
	if r.neatDB != nil {
		if err := r.neatDB.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	r.neatDB = nil
	r.db = nil
	return errors.Join(errs...)
}

// ShutdownWorkflows stops every workflow marked deployed in persistent storage
// without clearing that flag, allowing nodeadmin to resume them on next start.
func (r *appImplementation) ShutdownWorkflows(ctx context.Context) error {
	if r == nil || r.workflowsStopped {
		return nil
	}
	r.workflowsStopped = true
	if r.nodeStore == nil || r.engine == nil {
		return nil
	}
	workflows, err := r.nodeStore.WorkflowList(ctx, nodestore.WorkflowQuery())
	if err != nil {
		return fmt.Errorf("list deployed workflows: %w", err)
	}
	var errs []error
	for _, workflow := range workflows {
		if workflow == nil || !workflow.GetDeployed() {
			continue
		}
		if err := r.engine.StopWorkflow(workflow.GetID()); err != nil {
			errs = append(errs, fmt.Errorf("stop workflow %s: %w", workflow.GetID(), err))
		}
	}
	return errors.Join(errs...)
}

// GetConfig returns the application configuration.
func (r *appImplementation) GetConfig() config.ConfigInterface {
	if r == nil {
		return nil
	}
	return r.cfg
}

// SetConfig sets the application configuration.
func (r *appImplementation) SetConfig(cfg config.ConfigInterface) { r.cfg = cfg }

// GetDatabase returns the SQL database handle.
func (r *appImplementation) GetDatabase() *sql.DB { return r.db }

// SetDatabase sets the SQL database handle.
func (r *appImplementation) SetDatabase(db *sql.DB) { r.db = db }

// GetNeatDatabase returns the neat database wrapper.
func (r *appImplementation) GetNeatDatabase() *neatdatabase.Database { return r.neatDB }

// SetNeatDatabase sets the neat database wrapper.
func (r *appImplementation) SetNeatDatabase(db *neatdatabase.Database) { r.neatDB = db }

// GetNodeStore returns the workflow persistence store.
func (r *appImplementation) GetNodeStore() nodestore.StoreInterface { return r.nodeStore }

// GetWorkflowEngine returns the workflow execution engine.
func (r *appImplementation) GetWorkflowEngine() *noderunner.WorkflowEngine { return r.engine }

// GetNodeAdmin returns the mounted admin handler.
func (r *appImplementation) GetNodeAdmin() nodeadmin.Interface { return r.admin }

// GetAuthManager returns the single-admin auth manager.
func (r *appImplementation) GetAuthManager() *auth.Manager { return r.authManager }

// GetLogger returns the application logger.
func (r *appImplementation) GetLogger() *slog.Logger { return r.logger }

// SetLogger sets the application logger.
func (r *appImplementation) SetLogger(l *slog.Logger) { r.logger = l }
