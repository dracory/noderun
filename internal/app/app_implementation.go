package app

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"github.com/dracory/noderun/internal/auth"
	"github.com/dracory/noderun/internal/config"
	"github.com/dracory/noderun/internal/secrets"

	"github.com/dracory/entitystore"
	neatdatabase "github.com/dracory/neat/database"
	"github.com/dracory/nodeadmin"
	"github.com/dracory/nodebase"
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

// MigrateDatabase opens the configured database and runs the schema migrations
// needed by NodeRun's entity store. It is intended for one-off upgrades with
// an owner account when the runtime database account cannot execute DDL.
func MigrateDatabase(cfg config.ConfigInterface) error {
	if cfg == nil {
		return errors.New("cfg is nil")
	}
	if migrationUsesLocalDataDir(cfg) {
		if err := os.MkdirAll(cfg.GetDataDir(), 0o700); err != nil {
			return fmt.Errorf("create data directory: %w", err)
		}
	}
	neatDB, err := databaseOpen(cfg)
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer func() { _ = neatDB.Close() }()
	db, err := neatDB.DB()
	if err != nil {
		return fmt.Errorf("database handle: %w", err)
	}

	tablePrefix := ""
	if conn := cfg.GetDatabaseConnectionByName(cfg.GetDatabaseDefaultConnection()); conn != nil {
		tablePrefix = conn.GetPrefix()
	}
	_, err = entitystore.NewStore(entitystore.NewStoreOptions{
		DB:                 db,
		EntityTableName:    tablePrefix + "entity",
		AttributeTableName: tablePrefix + "attribute",
		AutomigrateEnabled: true,
		DebugEnabled:       cfg.GetAppDebug(),
	})
	if err != nil {
		return fmt.Errorf("run database migrations: %w", err)
	}
	return nil
}

func migrationUsesLocalDataDir(cfg config.ConfigInterface) bool {
	conn := cfg.GetDatabaseConnectionByName(cfg.GetDatabaseDefaultConnection())
	return conn != nil && conn.GetDriver() == "sqlite" && conn.GetDatabase() != ":memory:"
}

func entityStoreError(err error) error {
	message := strings.ToLower(err.Error())
	if strings.Contains(message, "alter") && (strings.Contains(message, "denied") || strings.Contains(message, "privilege")) {
		return fmt.Errorf("entity store migration: %w; run `noderun migrate-database` once with a database owner account, using the same database settings and DB_PREFIX, then restart NodeRun", err)
	}
	return fmt.Errorf("entity store: %w", err)
}

// New constructs the application and wires the database, workflow store,
// execution engine, and admin UI together.
func New(cfg config.ConfigInterface) (AppInterface, error) {
	if cfg == nil {
		return nil, errors.New("cfg is nil")
	}
	if cfg.GetAdminPassword() != "" {
		return nil, errors.New("NODERUN_ADMIN_PASSWORD is no longer supported; run `noderun hash-password` and configure NODERUN_ADMIN_PASSWORD_HASH instead")
	}
	secureCookies := strings.HasPrefix(strings.ToLower(strings.TrimSpace(cfg.GetAppUrl())), "https://")
	secureCookiesConfigured := cfg.GetSecureCookies() != ""
	if secureCookiesConfigured {
		secureCookies = cfg.GetSecureCookies() == "true"
	}
	adminCookieName := auth.SessionCookieName(cfg.GetAppUrl())
	authManager, err := auth.NewManager(auth.Options{
		PasswordHash:            cfg.GetAdminPasswordHash(),
		SecureCookies:           secureCookies,
		SecureCookiesConfigured: secureCookiesConfigured,
		TrustProxy:              cfg.GetTrustProxy(),
		AllowInsecureHTTP:       cfg.GetAllowInsecureHTTP(),
		CookieName:              adminCookieName,
	})
	if err != nil {
		return nil, err
	}
	if err := os.MkdirAll(cfg.GetDataDir(), 0o700); err != nil {
		return nil, fmt.Errorf("create data directory: %w", err)
	}

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))

	credentialKeyring, err := parseCredentialKeyring(cfg)
	if err != nil {
		return nil, err
	}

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
	cipher, err := newCredentialCipher(key, credentialKeyring)
	if err != nil {
		_ = neatDB.Close()
		return nil, fmt.Errorf("credential cipher: %w", err)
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
		_ = neatDB.Close()
		return nil, entityStoreError(err)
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

	engine := noderunner.NewWorkflowEngine()
	engine.RunnerID = instanceRunnerID(cfg)
	engine.RunnerVersion = config.Version
	engine.HTTPAuthChallengePolicy = authManager.HTTPAuthChallengeAllowed
	if !cfg.GetExposeAdminSessionCookie() {
		engine.RedactedHTTPRequestCookies = []string{adminCookieName}
	}
	engine.AllowExec = cfg.GetAllowExec()
	engine.MaxSteps = cfg.GetMaxSteps()
	if configuredRoot := cfg.GetFileRoot(); configuredRoot != "" {
		root := resolveConfiguredFileRoot(configuredRoot)
		if info, err := os.Stat(root); err != nil {
			if !os.IsNotExist(err) {
				_ = neatDB.Close()
				return nil, fmt.Errorf("inspect file root: %w", err)
			}
			if err := os.MkdirAll(root, 0o700); err != nil {
				_ = neatDB.Close()
				return nil, fmt.Errorf("create file root: %w", err)
			}
		} else if !info.IsDir() {
			_ = neatDB.Close()
			return nil, fmt.Errorf("file root %q is not a directory", root)
		}
		engine.FileRoot = root
		engine.FileAccess = nodebase.FileAccessConfined
	}
	if cfg.GetFileRootUnrestricted() {
		engine.FileAccess = nodebase.FileAccessUnrestricted
		logger.Warn("unrestricted filesystem access enabled for flow file nodes", "config", config.KEY_FILE_ROOT_UNRESTRICTED)
	}
	fileRootLog := engine.FileRoot
	if fileRootLog == "" {
		fileRootLog = "disabled"
	}
	var maxStepsLog any = engine.MaxStepsLimit(nil)
	if cfg.GetMaxSteps() < 0 {
		maxStepsLog = "disabled"
	}
	logger.Info("engine limits", "exec", engine.AllowExec, "file_root", fileRootLog, "file_access", engine.FileAccessMode().String(), "max_steps", maxStepsLog)

	// Install the persistent context store before nodeadmin.New starts
	// ResumeDeployed; nodeadmin preserves a caller-supplied ContextStore.
	// Seed before resume so On Start scripts see the current APP_URL. runServer
	// resolves port-0 APP_URL before app.New. Every boot rewrites the value,
	// so instances sharing one database must use the same canonical APP_URL,
	// and flow writes to global.base_url are overwritten on restart.
	if err := engine.ConfigureEntityContextStore(nodeStore); err != nil {
		logger.Warn("failed to configure persistent context store", "error", err)
	}
	if err := engine.ResolvedContextStore().SetContext(nodebase.ContextScopeGlobal, "", "base_url", cfg.GetAppUrl()); err != nil {
		logger.Warn("failed to set global.base_url", "error", err)
	}

	admin, err := nodeadmin.New(nodeadmin.Options{
		Store:             nodeStore,
		Engine:            engine,
		AdminHomeURL:      "/",
		NodeAdminURL:      "/",
		EndpointBasePath:  "/",
		IsAccessAllowed:   authManager.IsAuthenticated,
		OnUnauthorized:    authManager.Unauthorized,
		GetAuthUserID:     authManager.AuthUserID,
		HTTPAuthenticator: authManager.AuthenticateNodeRequest,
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

// ShutdownWorkflows stops this process's running workflows without clearing
// their persisted deployed flags, allowing nodeadmin to resume them on next start.
func (r *appImplementation) ShutdownWorkflows(ctx context.Context) error {
	if r == nil || r.workflowsStopped {
		return nil
	}
	r.workflowsStopped = true
	if r.engine == nil {
		return nil
	}
	var errs []error
	for _, workflow := range r.engine.RunningWorkflows() {
		if workflow == nil {
			continue
		}
		if err := r.engine.StopWorkflow(workflow.GetID()); err != nil {
			errs = append(errs, fmt.Errorf("stop workflow %s: %w", workflow.GetID(), err))
		}
	}
	return errors.Join(errs...)
}

// resolveConfiguredFileRoot resolves symlinks before parent segments the
// way the filesystem does. filepath.Clean alone is lexical and chooses the
// wrong directory for paths such as link/../file-root when link is a
// symlink. Missing trailing components are appended after the deepest
// existing ancestor so a not-yet-created root can still be validated and
// created.
func resolveConfiguredFileRoot(path string) string {
	if resolved, err := filepath.EvalSymlinks(path); err == nil {
		return resolved
	}
	missing := []string{}
	cur := path
	for {
		parent := filepath.Dir(cur)
		if parent == cur {
			return filepath.Clean(path)
		}
		missing = append(missing, filepath.Base(cur))
		cur = parent
		if resolved, err := filepath.EvalSymlinks(cur); err == nil {
			for i := len(missing) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, missing[i])
			}
			return resolved
		}
	}
}

func instanceRunnerID(cfg config.ConfigInterface) string {
	hostname, err := os.Hostname()
	if err != nil || hostname == "" {
		hostname = "unknown"
	}
	identity := hostname + "|" + cfg.GetAppHost() + "|" + cfg.GetAppPort()
	sum := sha256.Sum256([]byte(identity))
	return "noderun-" + hex.EncodeToString(sum[:12])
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
