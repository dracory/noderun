package config

import (
	"os"
	"strings"

	"github.com/dracory/env"
)

// envValidator is a local alias for env.Validator for use in config loaders.
type envValidator = env.Validator

// Overrides contains CLI flag values. Non-empty values win over environment
// variables, which in turn win over .env values and defaults.
type Overrides struct {
	Host    string
	Port    string
	DataDir string
}

// secretString preserves whitespace in plain secret values while retaining
// the environment package's encoded value forms.
func secretString(key string) string {
	raw := os.Getenv(key)
	trimmed := strings.TrimSpace(raw)
	if strings.HasPrefix(trimmed, "base64:") || strings.HasPrefix(trimmed, "obfuscated:") {
		return env.GetString(key)
	}
	return raw
}

// ============================================================================
// Main Config Interface
// ============================================================================

// ConfigInterface defines the contract for application configuration.
type ConfigInterface interface {
	AppConfigInterface
	DatabaseConfigInterface
}

// AppConfigInterface defines application-level configuration methods.
type AppConfigInterface interface {
	SetAppName(string)
	GetAppName() string

	SetAppEnv(string)
	GetAppEnv() string

	SetAppHost(string)
	GetAppHost() string

	SetAppPort(string)
	GetAppPort() string

	SetAppUrl(string)
	GetAppUrl() string

	SetAppDebug(bool)
	GetAppDebug() bool

	SetDataDir(string)
	GetDataDir() string

	GetCredentialsKey() string
	GetCredentialsKeyring() string
	GetAdminPassword() string
	GetAdminPasswordHash() string
	GetTLSCertFile() string
	GetTLSKeyFile() string
	GetTrustProxy() bool
	GetAllowInsecureHTTP() bool
	GetSecureCookies() string
	GetExposeAdminSessionCookie() bool
	GetHTTPReadTimeoutSeconds() int
	GetHTTPWriteTimeoutSeconds() int
	GetFileRoot() string
	GetFileRootUnrestricted() bool
	GetAllowExec() bool
	GetMaxSteps() int

	IsEnvDevelopment() bool
	IsEnvLocal() bool
	IsEnvProduction() bool
	IsEnvStaging() bool
	IsEnvTesting() bool
}

// DatabaseConnectionConfigInterface defines a single database connection.
type DatabaseConnectionConfigInterface interface {
	GetName() string
	GetDriver() string
	GetHost() string
	GetPort() string
	GetDatabase() string
	GetUsername() string
	GetPassword() string
	GetSSLMode() string
	GetCharset() string
	GetTimezone() string
	GetDSN() string
	GetPrefix() string
	GetMaxOpenConns() int
	GetMaxIdleConns() int
	GetConnMaxLifetimeSeconds() int
	GetConnMaxIdleTimeSeconds() int
}

// DatabaseConfigInterface defines database configuration methods.
type DatabaseConfigInterface interface {
	SetDatabaseDefaultConnection(string)
	GetDatabaseDefaultConnection() string

	GetDatabaseConnections() []DatabaseConnectionConfigInterface
	GetDatabaseConnectionByName(name string) DatabaseConnectionConfigInterface
}

// configImplementation holds all configuration values.
type configImplementation struct {
	appName  string
	appEnv   string
	appHost  string
	appPort  string
	appUrl   string
	appDebug bool

	dataDir                  string
	credentialsKey           string
	credentialsKeyring       string
	adminPassword            string
	adminPasswdHash          string
	tlsCertFile              string
	tlsKeyFile               string
	trustProxy               bool
	allowInsecureHTTP        bool
	secureCookies            string
	exposeAdminSessionCookie bool
	httpReadTimeoutSeconds   int
	httpWriteTimeoutSeconds  int
	fileRoot                 string
	fileRootUnrestricted     bool
	allowExec                bool
	maxSteps                 int

	databaseConnections map[string]DatabaseConnectionConfigInterface
}

// New constructs a new configuration instance.
func New() ConfigInterface {
	return &configImplementation{}
}

// NewFromEnv constructs configuration using defaults, then .env, then the
// process environment, then the supplied CLI overrides.
func NewFromEnv(overrides ...Overrides) (ConfigInterface, error) {
	env.Load(".env")

	v := &envValidator{}
	cfg := &configImplementation{}

	appURLConfigured := env.GetString(KEY_APP_URL) != ""
	cfg.setAppConfig(appConfig(v))
	cfg.setDatabaseConfig(databaseConfig(v, cfg.GetDataDir()))

	if len(overrides) > 0 {
		override := overrides[0]
		if override.Host != "" {
			cfg.SetAppHost(override.Host)
		}
		if override.Port != "" {
			cfg.SetAppPort(override.Port)
		}
		if override.DataDir != "" {
			cfg.SetDataDir(override.DataDir)
			cfg.setDatabaseConfig(databaseConfig(v, cfg.GetDataDir()))
		}
	}
	if !appURLConfigured {
		cfg.SetAppUrl(defaultAppURL(cfg.GetAppHost(), cfg.GetAppPort(), cfg.GetTLSCertFile() != ""))
	}

	validateAppSettings(v, cfg)
	if err := v.Err(); err != nil {
		return nil, err
	}

	return cfg, nil
}

// Ensure configImplementation satisfies ConfigInterface.
var _ ConfigInterface = (*configImplementation)(nil)

func (c *configImplementation) setAppConfig(s appSettings) {
	c.appName = s.name
	c.appUrl = s.url
	c.appHost = s.host
	c.appPort = s.port
	c.appEnv = s.env
	c.appDebug = s.debug
	c.dataDir = s.dataDir
	c.credentialsKey = s.credentialsKey
	c.credentialsKeyring = s.credentialsKeyring
	c.adminPassword = s.adminPassword
	c.adminPasswdHash = s.adminPasswdHash
	c.tlsCertFile = s.tlsCertFile
	c.tlsKeyFile = s.tlsKeyFile
	c.trustProxy = s.trustProxy
	c.allowInsecureHTTP = s.allowInsecureHTTP
	c.secureCookies = s.secureCookies
	c.exposeAdminSessionCookie = s.exposeAdminSessionCookie
	c.httpReadTimeoutSeconds = s.httpReadTimeoutSeconds
	c.httpWriteTimeoutSeconds = s.httpWriteTimeoutSeconds
	c.fileRoot = s.fileRoot
	c.fileRootUnrestricted = s.fileRootUnrestricted
	c.allowExec = s.allowExec
	c.maxSteps = s.maxSteps
}

// SetAppName sets the application name.
func (c *configImplementation) SetAppName(v string) { c.appName = v }

// GetAppName returns the application name.
func (c *configImplementation) GetAppName() string { return c.appName }

// SetAppEnv sets the application environment.
func (c *configImplementation) SetAppEnv(v string) { c.appEnv = v }

// GetAppEnv returns the application environment.
func (c *configImplementation) GetAppEnv() string { return c.appEnv }

// SetAppHost sets the listen host.
func (c *configImplementation) SetAppHost(v string) { c.appHost = v }

// GetAppHost returns the listen host.
func (c *configImplementation) GetAppHost() string { return c.appHost }

// SetAppPort sets the listen port.
func (c *configImplementation) SetAppPort(v string) { c.appPort = v }

// GetAppPort returns the listen port.
func (c *configImplementation) GetAppPort() string { return c.appPort }

// SetAppUrl sets the external application URL.
func (c *configImplementation) SetAppUrl(v string) { c.appUrl = v }

// GetAppUrl returns the external application URL.
func (c *configImplementation) GetAppUrl() string { return c.appUrl }

// SetAppDebug sets debug mode.
func (c *configImplementation) SetAppDebug(v bool) { c.appDebug = v }

// GetAppDebug returns debug mode.
func (c *configImplementation) GetAppDebug() bool { return c.appDebug }

// SetDataDir sets the data directory.
func (c *configImplementation) SetDataDir(v string) { c.dataDir = v }

// GetDataDir returns the data directory.
func (c *configImplementation) GetDataDir() string { return c.dataDir }

// GetCredentialsKey returns the configured credential key override.
func (c *configImplementation) GetCredentialsKey() string { return c.credentialsKey }

// GetCredentialsKeyring returns the configured retired credential keyring JSON.
func (c *configImplementation) GetCredentialsKeyring() string { return c.credentialsKeyring }

// GetAdminPassword returns the removed plaintext password setting so startup can reject it explicitly.
func (c *configImplementation) GetAdminPassword() string { return c.adminPassword }

// GetAdminPasswordHash returns the admin password hash override.
func (c *configImplementation) GetAdminPasswordHash() string { return c.adminPasswdHash }

// GetTLSCertFile returns the optional TLS certificate file.
func (c *configImplementation) GetTLSCertFile() string { return c.tlsCertFile }

// GetTLSKeyFile returns the optional TLS private key file.
func (c *configImplementation) GetTLSKeyFile() string { return c.tlsKeyFile }

// GetTrustProxy reports whether sanitized proxy forwarding headers are trusted.
func (c *configImplementation) GetTrustProxy() bool { return c.trustProxy }

// GetAllowInsecureHTTP reports whether credential authentication is allowed on
// plaintext non-loopback HTTP transports as an explicit dangerous compatibility override.
func (c *configImplementation) GetAllowInsecureHTTP() bool { return c.allowInsecureHTTP }

// GetSecureCookies returns the explicit secure-cookie override: empty means
// automatic, otherwise the canonical string true or false.
func (c *configImplementation) GetSecureCookies() string { return c.secureCookies }

// GetExposeAdminSessionCookie reports whether workflows may receive NodeRun's
// own authenticated admin session cookie as message data.
func (c *configImplementation) GetExposeAdminSessionCookie() bool {
	return c.exposeAdminSessionCookie
}

// GetHTTPReadTimeoutSeconds returns the whole-request read deadline in seconds.
func (c *configImplementation) GetHTTPReadTimeoutSeconds() int {
	return c.httpReadTimeoutSeconds
}

// GetHTTPWriteTimeoutSeconds returns the response write deadline in seconds.
func (c *configImplementation) GetHTTPWriteTimeoutSeconds() int {
	return c.httpWriteTimeoutSeconds
}

// GetFileRoot returns the configured filesystem root for flow file nodes.
func (c *configImplementation) GetFileRoot() string { return c.fileRoot }

// GetFileRootUnrestricted reports whether unrestricted filesystem access was explicitly enabled.
func (c *configImplementation) GetFileRootUnrestricted() bool { return c.fileRootUnrestricted }

// GetAllowExec reports whether exec nodes may run system commands.
func (c *configImplementation) GetAllowExec() bool { return c.allowExec }

// GetMaxSteps returns the configured engine step quota override.
func (c *configImplementation) GetMaxSteps() int { return c.maxSteps }

// IsEnvDevelopment reports whether the environment is development.
func (c *configImplementation) IsEnvDevelopment() bool {
	return c.appEnv == APP_ENVIRONMENT_DEVELOPMENT
}

// IsEnvLocal reports whether the environment is local.
func (c *configImplementation) IsEnvLocal() bool { return c.appEnv == APP_ENVIRONMENT_LOCAL }

// IsEnvProduction reports whether the environment is production.
func (c *configImplementation) IsEnvProduction() bool { return c.appEnv == APP_ENVIRONMENT_PRODUCTION }

// IsEnvStaging reports whether the environment is staging.
func (c *configImplementation) IsEnvStaging() bool { return c.appEnv == APP_ENVIRONMENT_STAGING }

// IsEnvTesting reports whether the environment is testing.
func (c *configImplementation) IsEnvTesting() bool { return c.appEnv == APP_ENVIRONMENT_TESTING }

func (c *configImplementation) setDatabaseConfig(conns map[string]DatabaseConnectionConfigInterface) {
	c.databaseConnections = conns
}

func (c *configImplementation) defaultConnection() DatabaseConnectionConfigInterface {
	if c == nil {
		return nil
	}
	for _, conn := range c.databaseConnections {
		if s, ok := conn.(*databaseConnectionSettings); ok && s.isDefault {
			return conn
		}
	}
	return nil
}

// SetDatabaseDefaultConnection renames the default connection.
func (c *configImplementation) SetDatabaseDefaultConnection(v string) {
	if v == "" {
		return
	}
	for name, conn := range c.databaseConnections {
		s, ok := conn.(*databaseConnectionSettings)
		if !ok || !s.isDefault {
			continue
		}
		if name == v {
			return
		}
		s.name = v
		c.databaseConnections[v] = conn
		delete(c.databaseConnections, name)
		return
	}
}

// GetDatabaseDefaultConnection returns the default connection name.
func (c *configImplementation) GetDatabaseDefaultConnection() string {
	if conn := c.defaultConnection(); conn != nil {
		return conn.GetName()
	}
	return ""
}

// GetDatabaseConnections returns all configured database connections.
func (c *configImplementation) GetDatabaseConnections() []DatabaseConnectionConfigInterface {
	if c == nil || len(c.databaseConnections) == 0 {
		return nil
	}
	conns := make([]DatabaseConnectionConfigInterface, 0, len(c.databaseConnections))
	for _, conn := range c.databaseConnections {
		conns = append(conns, conn)
	}
	return conns
}

// GetDatabaseConnectionByName returns one configured connection.
func (c *configImplementation) GetDatabaseConnectionByName(name string) DatabaseConnectionConfigInterface {
	if c == nil || c.databaseConnections == nil {
		return nil
	}
	return c.databaseConnections[name]
}
