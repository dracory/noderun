package config

import (
	"encoding/base64"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"

	"github.com/dracory/envenc"
)

// appConfig reads application configuration from environment variables.
func appConfig(env *envValidator) appSettings {
	if err := validateEncodedValue(KEY_DATA_DIR); err != nil {
		env.Add(err)
	}
	dataDir := env.GetStringOrDefault(KEY_DATA_DIR, DefaultDataDir())
	host := env.GetStringOrDefault(KEY_APP_HOST, "127.0.0.1")
	port := env.GetStringOrDefault(KEY_APP_PORT, "8080")
	tlsCertFile := env.GetString(KEY_TLS_CERT_FILE)
	url := env.GetStringOrDefault(KEY_APP_URL, defaultAppURL(host, port, tlsCertFile != ""))
	httpReadTimeoutSeconds := 30
	if raw := strings.TrimSpace(env.GetString(KEY_HTTP_READ_TIMEOUT_SECONDS)); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			env.Add(fmt.Errorf("%s must be an integer number of seconds: %w", KEY_HTTP_READ_TIMEOUT_SECONDS, err))
		} else {
			httpReadTimeoutSeconds = parsed
		}
	}
	httpWriteTimeoutSeconds := 0
	if raw := strings.TrimSpace(env.GetString(KEY_HTTP_WRITE_TIMEOUT_SECONDS)); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			env.Add(fmt.Errorf("%s must be an integer number of seconds: %w", KEY_HTTP_WRITE_TIMEOUT_SECONDS, err))
		} else {
			httpWriteTimeoutSeconds = parsed
		}
	}
	secureCookies := ""
	if raw := strings.TrimSpace(env.GetString(KEY_SECURE_COOKIES)); raw != "" {
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			env.Add(fmt.Errorf("%s must be true or false when set: %w", KEY_SECURE_COOKIES, err))
		} else {
			secureCookies = strconv.FormatBool(parsed)
		}
	}
	maxSteps := 0
	if raw := strings.TrimSpace(env.GetString(KEY_MAX_STEPS)); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil {
			env.Add(fmt.Errorf("%s must be an integer: %w", KEY_MAX_STEPS, err))
		} else {
			maxSteps = parsed
		}
	}
	return appSettings{
		name:               env.GetStringOrDefault(KEY_APP_NAME, "NodeRun"),
		url:                url,
		host:               host,
		port:               port,
		env:                env.GetStringOrDefault(KEY_APP_ENVIRONMENT, APP_ENVIRONMENT_LOCAL),
		debug:              env.GetBool(KEY_APP_DEBUG),
		dataDir:            dataDir,
		credentialsKey:     secretString(KEY_CREDENTIALS_KEY),
		credentialsKeyring: secretString(KEY_CREDENTIALS_KEYRING),
		// Deliberate legacy detection only: app.New rejects this removed setting
		// with a migration error. Remove together with the reset-password shim.
		adminPassword:            secretString(KEY_ADMIN_PASSWORD),
		adminPasswdHash:          env.GetString(KEY_ADMIN_PASSWORD_HASH),
		tlsCertFile:              tlsCertFile,
		tlsKeyFile:               env.GetString(KEY_TLS_KEY_FILE),
		trustProxy:               env.GetBool(KEY_TRUST_PROXY),
		allowInsecureHTTP:        env.GetBool(KEY_ALLOW_INSECURE_HTTP),
		secureCookies:            secureCookies,
		exposeAdminSessionCookie: env.GetBool(KEY_EXPOSE_ADMIN_SESSION_COOKIE),
		httpReadTimeoutSeconds:   httpReadTimeoutSeconds,
		httpWriteTimeoutSeconds:  httpWriteTimeoutSeconds,
		fileRoot:                 strings.TrimSpace(env.GetString(KEY_FILE_ROOT)),
		fileRootUnrestricted:     env.GetBool(KEY_FILE_ROOT_UNRESTRICTED),
		allowExec:                env.GetBool(KEY_ALLOW_EXEC),
		maxSteps:                 maxSteps,
	}
}

func validateEncodedValue(key string) error {
	value := strings.TrimSpace(os.Getenv(key))
	if strings.HasPrefix(value, "base64:") {
		if _, err := base64.URLEncoding.DecodeString(strings.TrimPrefix(value, "base64:")); err != nil {
			return fmt.Errorf("%s has invalid base64 encoding: %w", key, err)
		}
	}
	if strings.HasPrefix(value, "obfuscated:") {
		if _, err := envenc.Deobfuscate(strings.TrimPrefix(value, "obfuscated:")); err != nil {
			return fmt.Errorf("%s has invalid obfuscated encoding: %w", key, err)
		}
	}
	return nil
}

// appSettings holds the application-level configuration values.
type appSettings struct {
	name                     string
	url                      string
	host                     string
	port                     string
	env                      string
	debug                    bool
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
}

// DefaultDataDir returns the per-user data directory used when neither the
// --data-dir flag nor NODERUN_DATA_DIR is set.
func DefaultDataDir() string {
	if runtime.GOOS == "windows" {
		if dir := os.Getenv("LocalAppData"); dir != "" {
			return filepath.Join(dir, "NodeRun")
		}
	}
	if runtime.GOOS == "darwin" {
		if home, err := os.UserHomeDir(); err == nil {
			return filepath.Join(home, "Library", "Application Support", "NodeRun")
		}
	}
	if dir := os.Getenv("XDG_DATA_HOME"); dir != "" {
		return filepath.Join(dir, "noderun")
	}
	if home, err := os.UserHomeDir(); err == nil {
		return filepath.Join(home, ".local", "share", "noderun")
	}
	return filepath.Join(".", "noderun-data")
}

func defaultAppURL(host, port string, tlsEnabled bool) string {
	displayHost := host
	if displayHost == "" || displayHost == "0.0.0.0" || displayHost == "::" {
		displayHost = "127.0.0.1"
	}
	scheme := "http"
	if tlsEnabled {
		scheme = "https"
	}
	return (&url.URL{Scheme: scheme, Host: net.JoinHostPort(displayHost, port)}).String()
}

func validateAppSettings(env *envValidator, cfg ConfigInterface) {
	if cfg.GetAppHost() == "" {
		env.Add(fmt.Errorf("%s must not be empty", KEY_APP_HOST))
	}
	port, err := strconv.Atoi(cfg.GetAppPort())
	if err != nil || port < 0 || port > 65535 {
		env.Add(fmt.Errorf("%s must be a TCP port between 0 and 65535", KEY_APP_PORT))
	}
	switch cfg.GetAppEnv() {
	case APP_ENVIRONMENT_LOCAL, APP_ENVIRONMENT_DEVELOPMENT, APP_ENVIRONMENT_STAGING, APP_ENVIRONMENT_PRODUCTION, APP_ENVIRONMENT_TESTING:
	default:
		env.Add(fmt.Errorf("%s must be one of local, development, staging, production, testing", KEY_APP_ENVIRONMENT))
	}
	if cfg.GetDataDir() == "" {
		env.Add(fmt.Errorf("%s must not be empty", KEY_DATA_DIR))
	}
	if timeout := cfg.GetHTTPReadTimeoutSeconds(); timeout < 0 || timeout > 86400 {
		env.Add(fmt.Errorf("%s must be between 0 and 86400 seconds", KEY_HTTP_READ_TIMEOUT_SECONDS))
	}
	if timeout := cfg.GetHTTPWriteTimeoutSeconds(); timeout < 0 || timeout > 86400 {
		env.Add(fmt.Errorf("%s must be between 0 and 86400 seconds", KEY_HTTP_WRITE_TIMEOUT_SECONDS))
	}
	if value := cfg.GetSecureCookies(); value != "" && value != "true" && value != "false" {
		env.Add(fmt.Errorf("%s must be true or false when set", KEY_SECURE_COOKIES))
	}
	if cfg.GetFileRoot() != "" && !filepath.IsAbs(cfg.GetFileRoot()) {
		env.Add(fmt.Errorf("%s must be an absolute path", KEY_FILE_ROOT))
	}
	if cfg.GetFileRoot() != "" && cfg.GetFileRootUnrestricted() {
		env.Add(fmt.Errorf("%s and %s must not both be set", KEY_FILE_ROOT, KEY_FILE_ROOT_UNRESTRICTED))
	}
	if (cfg.GetTLSCertFile() == "") != (cfg.GetTLSKeyFile() == "") {
		env.Add(fmt.Errorf("%s and %s must either both be set or both be empty", KEY_TLS_CERT_FILE, KEY_TLS_KEY_FILE))
	}
	for key, path := range map[string]string{KEY_TLS_CERT_FILE: cfg.GetTLSCertFile(), KEY_TLS_KEY_FILE: cfg.GetTLSKeyFile()} {
		if path == "" {
			continue
		}
		if info, err := os.Stat(path); err != nil || info.IsDir() {
			env.Add(fmt.Errorf("%s must be a readable file", key))
		}
	}
}
