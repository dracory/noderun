package config

// Application environment names.
const (
	APP_ENVIRONMENT_DEVELOPMENT = "development"
	APP_ENVIRONMENT_LOCAL       = "local"
	APP_ENVIRONMENT_PRODUCTION  = "production"
	APP_ENVIRONMENT_STAGING     = "staging"
	APP_ENVIRONMENT_TESTING     = "testing"
)

// Database driver names.
const (
	driverSQLite   = "sqlite"
	driverTurso    = "turso"
	driverMySQL    = "mysql"
	driverPostgres = "postgres"

	defaultConnectionName = "default"
)

// Application environment variable keys.
const (
	KEY_APP_DEBUG       = "APP_DEBUG"
	KEY_APP_ENVIRONMENT = "APP_ENV"
	KEY_APP_NAME        = "APP_NAME"
	KEY_APP_URL         = "APP_URL"
	KEY_APP_HOST        = "APP_HOST"
	KEY_APP_PORT        = "APP_PORT"
)

// NodeRun environment variable keys.
const (
	KEY_DATA_DIR                    = "NODERUN_DATA_DIR"
	KEY_CREDENTIALS_KEY             = "NODERUN_CREDENTIALS_KEY"
	KEY_CREDENTIALS_KEYRING         = "NODERUN_CREDENTIALS_KEYRING"
	KEY_CREDENTIALS_NEW_KEY         = "NODERUN_CREDENTIALS_NEW_KEY"
	KEY_ADMIN_PASSWORD              = "NODERUN_ADMIN_PASSWORD"
	KEY_ADMIN_PASSWORD_HASH         = "NODERUN_ADMIN_PASSWORD_HASH"
	KEY_TLS_CERT_FILE               = "NODERUN_TLS_CERT_FILE"
	KEY_TLS_KEY_FILE                = "NODERUN_TLS_KEY_FILE"
	KEY_TRUST_PROXY                 = "NODERUN_TRUST_PROXY"
	KEY_ALLOW_INSECURE_HTTP         = "NODERUN_ALLOW_INSECURE_HTTP"
	KEY_SECURE_COOKIES              = "NODERUN_SECURE_COOKIES"
	KEY_EXPOSE_ADMIN_SESSION_COOKIE = "NODERUN_EXPOSE_ADMIN_SESSION_COOKIE"
	KEY_HTTP_READ_TIMEOUT_SECONDS   = "NODERUN_HTTP_READ_TIMEOUT_SECONDS"
	KEY_HTTP_WRITE_TIMEOUT_SECONDS  = "NODERUN_HTTP_WRITE_TIMEOUT_SECONDS"
	KEY_FILE_ROOT                   = "NODERUN_FILE_ROOT"
	KEY_FILE_ROOT_UNRESTRICTED      = "NODERUN_FILE_ROOT_UNRESTRICTED"
	KEY_ALLOW_EXEC                  = "NODERUN_ALLOW_EXEC"
	KEY_MAX_STEPS                   = "NODERUN_MAX_STEPS"
)

// Database environment variable keys for the default connection.
const (
	KEY_DEFAULT_DB_DRIVER                     = "DB_DRIVER"
	KEY_DEFAULT_DB_HOST                       = "DB_HOST"
	KEY_DEFAULT_DB_PORT                       = "DB_PORT"
	KEY_DEFAULT_DB_DATABASE                   = "DB_DATABASE"
	KEY_DEFAULT_DB_USERNAME                   = "DB_USERNAME"
	KEY_DEFAULT_DB_PASSWORD                   = "DB_PASSWORD"
	KEY_DEFAULT_DB_SSL_MODE                   = "DB_SSL_MODE"
	KEY_DEFAULT_DB_CHARSET                    = "DB_CHARSET"
	KEY_DEFAULT_DB_TIMEZONE                   = "DB_TIMEZONE"
	KEY_DEFAULT_DB_DSN                        = "DB_DSN"
	KEY_DEFAULT_DB_PREFIX                     = "DB_PREFIX"
	KEY_DEFAULT_DB_MAX_OPEN_CONNS             = "DB_MAX_OPEN_CONNS"
	KEY_DEFAULT_DB_MAX_IDLE_CONNS             = "DB_MAX_IDLE_CONNS"
	KEY_DEFAULT_DB_CONN_MAX_LIFETIME_SECONDS  = "DB_CONN_MAX_LIFETIME_SECONDS"
	KEY_DEFAULT_DB_CONN_MAX_IDLE_TIME_SECONDS = "DB_CONN_MAX_IDLE_TIME_SECONDS"
)
