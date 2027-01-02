package main

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata"

	dracoryenv "github.com/dracory/env"
	"github.com/dracory/noderun/internal/app"
	"github.com/dracory/noderun/internal/auth"
	"github.com/dracory/noderun/internal/config"
	"github.com/dracory/noderun/internal/routes"
	"github.com/dracory/noderun/internal/secrets"
	"golang.org/x/term"
)

func main() {
	os.Exit(runCLI(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func runCLI(args []string, stdin *os.File, stdout, stderr io.Writer) int {
	if len(args) > 0 {
		switch args[0] {
		case "version":
			_, _ = fmt.Fprintf(stdout, "noderun version %s\n", config.Version)
			return 0
		case "hash-password":
			return runHashPassword(args[1:], stdin, stdout, stderr)
		case "generate-key":
			return runGenerateKey(args[1:], stdout, stderr)
		case "reset-password":
			_, _ = fmt.Fprintln(stderr, "noderun reset-password: file-based credentials were removed; run `noderun hash-password` and configure NODERUN_ADMIN_PASSWORD_HASH")
			return 1
		case "migrate-database":
			return runMigrateDatabase(args[1:], stdout, stderr)
		case "rotate-credentials":
			return runRotateCredentials(args[1:], stdin, stdout, stderr)
		case "import":
			return runImport(args[1:], stdout, stderr)
		case "export":
			return runExport(args[1:], stdout, stderr)
		case "backup":
			return runBackup(args[1:], stdout, stderr)
		case "flow":
			return runFlow(args[1:], stdout, stderr)
		case "help", "--help", "-h":
			printUsage(stdout)
			return 0
		}
	}

	fs := flag.NewFlagSet("noderun", flag.ContinueOnError)
	fs.SetOutput(stderr)
	host := fs.String("host", "", "listen host")
	port := fs.String("port", "", "listen port")
	dataDir := fs.String("data-dir", "", "data directory")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		_, _ = fmt.Fprintf(stderr, "unknown command %q\n", fs.Arg(0))
		printUsage(stderr)
		return 2
	}
	if err := runServer(config.Overrides{Host: *host, Port: *port, DataDir: *dataDir}); err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun:", err)
		return 1
	}
	return 0
}

func printUsage(w io.Writer) {
	_, _ = fmt.Fprint(w, `Usage:
  noderun [--host HOST] [--port PORT] [--data-dir DIR]
  noderun version
  noderun hash-password
  noderun generate-key
  noderun migrate-database [--data-dir DIR]
  noderun rotate-credentials [--data-dir DIR] [--dry-run] [--new-key-env NAME | --new-key-file PATH | --new-key-stdin]
  noderun import <file.json> [--name NAME] [--deploy] [--data-dir DIR]
  noderun export <workflow-id-or-name> -o FILE [--data-dir DIR]
  noderun backup [--out DIR] [--data-dir DIR]
  noderun flow export <workflow-id-or-name> --out DIR [--package NAME] [--data-dir DIR]
  noderun flow diff <workflow-id-or-name> --dir PKG [--data-dir DIR]

With no credential key in local/development, noderun serves configuration
instructions on 127.0.0.1:8080 without creating local state. Once configured,
SQLite uses the operating system's per-user data directory by default.
`)
}

func runHashPassword(args []string, stdin *os.File, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("hash-password", flag.ContinueOnError)
	fs.SetOutput(stderr)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		_, _ = fmt.Fprintf(stderr, "hash-password does not accept positional arguments\n")
		return 2
	}
	password, err := readNewPassword(stdin, stderr)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun hash-password:", err)
		return 1
	}
	hash, err := auth.HashPassword(password)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun hash-password:", err)
		return 1
	}
	_, _ = fmt.Fprintln(stdout, string(hash))
	return 0
}

func runGenerateKey(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("generate-key", flag.ContinueOnError)
	fs.SetOutput(stderr)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		_, _ = fmt.Fprintf(stderr, "generate-key does not accept positional arguments\n")
		return 2
	}
	key, err := secrets.GenerateKeyHex()
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun generate-key:", err)
		return 1
	}
	_, _ = fmt.Fprintln(stdout, key)
	return 0
}

func runMigrateDatabase(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("migrate-database", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDirFlag := fs.String("data-dir", "", "data directory")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		_, _ = fmt.Fprintf(stderr, "migrate-database does not accept positional arguments\n")
		return 2
	}
	cfg, err := config.NewFromEnv(config.Overrides{DataDir: *dataDirFlag})
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun migrate-database:", err)
		return 1
	}
	if err := app.MigrateDatabase(cfg); err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun migrate-database:", err)
		return 1
	}
	_, _ = fmt.Fprintln(stdout, "database migrations completed")
	return 0
}

func runRotateCredentials(args []string, stdin *os.File, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("rotate-credentials", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDirFlag := fs.String("data-dir", "", "data directory")
	dryRun := fs.Bool("dry-run", false, "count rows without rewriting them")
	newKeyEnv := fs.String("new-key-env", "", "environment variable containing the new credential key")
	newKeyFile := fs.String("new-key-file", "", "owner-only file containing the new credential key")
	newKeyStdin := fs.Bool("new-key-stdin", false, "read the new credential key from stdin")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		_, _ = fmt.Fprintf(stderr, "rotate-credentials does not accept positional arguments\n")
		return 2
	}

	keyText, err := readNewCredentialKey(stdin, stderr, *newKeyEnv, *newKeyFile, *newKeyStdin)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun rotate-credentials:", err)
		return 2
	}
	newKey, err := secrets.DecodeKey(keyText)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun rotate-credentials: new key:", err)
		return 2
	}
	cfg, err := config.NewFromEnv(config.Overrides{DataDir: *dataDirFlag})
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun rotate-credentials:", err)
		return 1
	}
	result, err := app.RotateCredentials(context.Background(), cfg, newKey, !*dryRun)
	if err != nil {
		if result != nil && result.Stats != nil {
			_, _ = fmt.Fprintf(stderr, "credential rotation incomplete: total=%d current=%d stale=%d resealed=%d failed=%d remaining=%d new_keyid=%s\n",
				result.Stats.Total, result.Stats.Current, result.Stats.Stale, result.Stats.Resealed, result.Stats.Failed, result.Stats.Remaining, result.CurrentKeyID)
		}
		_, _ = fmt.Fprintln(stderr, "noderun rotate-credentials:", err)
		return 1
	}
	if result == nil || result.Stats == nil {
		_, _ = fmt.Fprintln(stderr, "noderun rotate-credentials: rotation returned no statistics")
		return 1
	}

	if *dryRun {
		_, _ = fmt.Fprintf(stdout, "credential rotation dry run: total=%d current=%d stale=%d new_keyid=%s\n",
			result.Stats.Total, result.Stats.Current, result.Stats.Stale, result.CurrentKeyID)
		return 0
	}

	_, _ = fmt.Fprintf(stdout, "credential rotation complete: total=%d current=%d stale=%d resealed=%d failed=%d remaining=%d new_keyid=%s\n",
		result.Stats.Total, result.Stats.Current, result.Stats.Stale, result.Stats.Resealed, result.Stats.Failed, result.Stats.Remaining, result.CurrentKeyID)
	_, _ = fmt.Fprintln(stdout, "set this configuration before restarting NodeRun:")
	_, _ = fmt.Fprintf(stdout, "%s='%s'\n", config.KEY_CREDENTIALS_KEY, hex.EncodeToString(newKey))
	_, _ = fmt.Fprintf(stdout, "%s='{\"%s\":\"%s\"}'\n", config.KEY_CREDENTIALS_KEYRING, result.RetiredKeyID, result.RetiredKeyringValue)
	if result.RetiredKeyLegacyPath != "" {
		_, _ = fmt.Fprintf(stdout, "after verifying the restarted instance, delete the deprecated legacy key file %q\n", result.RetiredKeyLegacyPath)
	}
	_, _ = fmt.Fprintf(stdout, "after verifying the restarted instance, remove the retired key by clearing %s\n", config.KEY_CREDENTIALS_KEYRING)
	return 0
}

func readNewCredentialKey(stdin *os.File, stderr io.Writer, envName, filePath string, useStdin bool) (string, error) {
	sources := 0
	for _, selected := range []bool{envName != "", filePath != "", useStdin} {
		if selected {
			sources++
		}
	}
	if sources > 1 {
		return "", errors.New("choose only one new-key source")
	}
	if envName != "" {
		value, ok := os.LookupEnv(envName)
		if !ok || value == "" {
			return "", fmt.Errorf("environment variable %s is not set", envName)
		}
		return value, nil
	}
	if filePath != "" {
		return readNewCredentialKeyFile(filePath)
	}
	if useStdin {
		if stdin == nil {
			return "", errors.New("stdin is not available")
		}
		return readNewCredentialKeyStdin(stdin)
	}
	if value, ok := os.LookupEnv(config.KEY_CREDENTIALS_NEW_KEY); ok && value != "" {
		return value, nil
	}
	if stdin == nil {
		return "", fmt.Errorf("new key required; set %s, use --new-key-env, --new-key-file, or --new-key-stdin", config.KEY_CREDENTIALS_NEW_KEY)
	}
	if term.IsTerminal(int(stdin.Fd())) {
		_, _ = fmt.Fprint(stderr, "New credential key: ")
		key, err := term.ReadPassword(int(stdin.Fd()))
		_, _ = fmt.Fprintln(stderr)
		if err != nil {
			return "", err
		}
		if len(key) == 0 {
			return "", errors.New("new key is empty")
		}
		return string(key), nil
	}
	return readNewCredentialKeyStdin(stdin)
}

func readNewCredentialKeyStdin(stdin *os.File) (string, error) {
	reader := bufio.NewReader(stdin)
	key, err := readLine(reader)
	if err != nil {
		return "", err
	}
	if key == "" {
		return "", errors.New("new key is empty; pipe it on stdin or use another key source")
	}
	return key, nil
}

func readNewCredentialKeyFile(path string) (string, error) {
	info, err := os.Stat(path)
	if err != nil {
		return "", fmt.Errorf("read new key file: %w", err)
	}
	if info.IsDir() {
		return "", errors.New("new key file is a directory")
	}
	if runtime.GOOS != "windows" && info.Mode().Perm()&0o077 != 0 {
		return "", fmt.Errorf("new key file %q permissions must not allow group or other access", path)
	}
	contents, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read new key file: %w", err)
	}
	if len(contents) == 0 {
		return "", errors.New("new key file is empty")
	}
	return string(contents), nil
}

func readLine(input *bufio.Reader) (string, error) {
	line, err := input.ReadString('\n')
	line = strings.TrimRight(line, "\r\n")
	if err != nil && !errors.Is(err, io.EOF) {
		return "", err
	}
	return line, nil
}

func readNewPassword(stdin *os.File, stderr io.Writer) (string, error) {
	if term.IsTerminal(int(stdin.Fd())) {
		_, _ = fmt.Fprint(stderr, "New admin password: ")
		first, err := term.ReadPassword(int(stdin.Fd()))
		_, _ = fmt.Fprintln(stderr)
		if err != nil {
			return "", err
		}
		_, _ = fmt.Fprint(stderr, "Confirm admin password: ")
		second, err := term.ReadPassword(int(stdin.Fd()))
		_, _ = fmt.Fprintln(stderr)
		if err != nil {
			return "", err
		}
		if string(first) != string(second) {
			return "", errors.New("passwords do not match")
		}
		return string(first), nil
	}

	reader := bufio.NewReader(stdin)
	password, err := readLine(reader)
	if err != nil {
		return "", err
	}
	if password == "" {
		return "", errors.New("password is empty; pipe the new password on stdin or run interactively")
	}
	return password, nil
}

func useBoundPortInDerivedURL(cfg config.ConfigInterface, listener net.Listener) error {
	if cfg.GetAppPort() != "0" || dracoryenv.GetString(config.KEY_APP_URL) != "" {
		return nil
	}
	addr, ok := listener.Addr().(*net.TCPAddr)
	if !ok {
		return fmt.Errorf("listener address %T is not TCP", listener.Addr())
	}
	parsed, err := url.Parse(cfg.GetAppUrl())
	if err != nil {
		return fmt.Errorf("parse derived application URL: %w", err)
	}
	parsed.Host = net.JoinHostPort(parsed.Hostname(), strconv.Itoa(addr.Port))
	cfg.SetAppUrl(parsed.String())
	return nil
}

func newHTTPServer(cfg config.ConfigInterface, handler http.Handler, tlsConfig *tls.Config) *http.Server {
	readTimeout := time.Duration(cfg.GetHTTPReadTimeoutSeconds()) * time.Second
	writeTimeout := time.Duration(cfg.GetHTTPWriteTimeoutSeconds()) * time.Second
	readHeaderTimeout := 5 * time.Second
	if readTimeout > 0 && readTimeout < readHeaderTimeout {
		readHeaderTimeout = readTimeout
	}
	return &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
		WriteTimeout:      writeTimeout,
		TLSConfig:         tlsConfig,
	}
}

func configurationRequiredHandler(generatedKey string) http.Handler {
	page := `<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>NodeRun configuration required</title></head>
<body style="font-family:system-ui,sans-serif;margin:3rem auto;max-width:46rem;line-height:1.5;padding:0 1rem">
<h1>NodeRun is not configured</h1>
<p>NodeRun needs an explicitly provisioned credential encryption key before it can store credentials or start the workflow application.</p>
<p>Copy this line into the service environment or <code>.env</code>, then restart NodeRun:</p>
<pre style="background:#f4f4f4;padding:1rem;overflow-x:auto"><code>` + config.KEY_CREDENTIALS_KEY + `=` + generatedKey + `</code></pre>
<p>This value is generated in memory for this boot only and is never written to disk. If NodeRun restarts before you copy it, a different value will be shown.</p>
<p>Keep the key backed up with your other service secrets. Losing it makes previously stored credentials unrecoverable; rotating or regenerating it later must be a deliberate operator action.</p>
</body>
</html>`
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusServiceUnavailable)
		_, _ = io.WriteString(w, page)
	})
}

func printConfigurationRequiredBanner(w io.Writer, generatedKey, appURL string) {
	_, _ = fmt.Fprintf(w, `
============================================================
NodeRun is not configured.
Open %s for provisioning instructions, or set this environment
variable in the service environment or .env and restart:

%s=%s

This key is generated in memory for this boot only and is never
written to disk. Keep it backed up: losing it makes previously
stored credentials unrecoverable.
============================================================
`, appURL, config.KEY_CREDENTIALS_KEY, generatedKey)
}

func runConfigurationRequiredServer(cfg config.ConfigInterface, listener net.Listener, tlsConfig *tls.Config) error {
	generatedKey, err := secrets.GenerateKeyHex()
	if err != nil {
		_ = listener.Close()
		return fmt.Errorf("generate configuration-required credential key: %w", err)
	}
	printConfigurationRequiredBanner(os.Stderr, generatedKey, cfg.GetAppUrl())

	server := newHTTPServer(cfg, configurationRequiredHandler(generatedKey), tlsConfig)
	serveErr := make(chan error, 1)
	go func() {
		if tlsConfig != nil {
			serveErr <- server.ServeTLS(listener, "", "")
			return
		}
		serveErr <- server.Serve(listener)
	}()

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigs)

	logger := slog.New(slog.NewTextHandler(os.Stdout, nil))
	logger.Warn("noderun configuration required", "version", config.Version, "url", cfg.GetAppUrl(), "listen", listener.Addr().String(), "missing", config.KEY_CREDENTIALS_KEY)

	select {
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve configuration-required mode: %w", err)
		}
		return nil
	case <-sigs:
	}

	logger.Info("shutdown signal received")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	shutdownErr := server.Shutdown(shutdownCtx)
	shutdownCancel()
	if shutdownErr != nil {
		if err := server.Close(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			shutdownErr = errors.Join(shutdownErr, fmt.Errorf("close active HTTP connections: %w", err))
		}
	}
	if shutdownErr != nil {
		return fmt.Errorf("stop configuration-required HTTP server: %w", shutdownErr)
	}
	return nil
}

func runServer(overrides config.Overrides) error {
	cfg, err := config.NewFromEnv(overrides)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	address := net.JoinHostPort(cfg.GetAppHost(), cfg.GetAppPort())
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", address, err)
	}
	if err := useBoundPortInDerivedURL(cfg, listener); err != nil {
		_ = listener.Close()
		return err
	}

	var tlsConfig *tls.Config
	if cfg.GetTLSCertFile() != "" {
		certificate, err := tls.LoadX509KeyPair(cfg.GetTLSCertFile(), cfg.GetTLSKeyFile())
		if err != nil {
			_ = listener.Close()
			return fmt.Errorf("load TLS certificate and key: %w", err)
		}
		tlsConfig = &tls.Config{
			Certificates: []tls.Certificate{certificate},
			MinVersion:   tls.VersionTLS12,
		}
	}

	credentialKey, err := app.ResolveCredentialKey(cfg)
	if err != nil {
		_ = listener.Close()
		return fmt.Errorf("resolve credential key: %w", err)
	}
	if credentialKey.ConfigurationRequired {
		return runConfigurationRequiredServer(cfg, listener, tlsConfig)
	}

	a, err := app.New(cfg)
	if err != nil {
		_ = listener.Close()
		return fmt.Errorf("initialize app: %w", err)
	}
	defer func() {
		if err := a.Close(); err != nil {
			slog.Error("failed to close app", "error", err)
		}
	}()

	server := newHTTPServer(cfg, routes.CleanDuplicateSlashes(routes.Router(a)), tlsConfig)
	serveErr := make(chan error, 1)
	go func() {
		if tlsConfig != nil {
			serveErr <- server.ServeTLS(listener, "", "")
			return
		}
		serveErr <- server.Serve(listener)
	}()

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigs)

	a.GetLogger().Info("noderun started", "version", config.Version, "url", cfg.GetAppUrl(), "listen", listener.Addr().String(), "tls", cfg.GetTLSCertFile() != "")
	if cfg.GetTLSCertFile() == "" && !auth.IsLoopbackHost(cfg.GetAppHost()) {
		switch {
		case cfg.GetAllowInsecureHTTP():
			a.GetLogger().Warn("plaintext HTTP on a non-loopback listener with insecure credential authentication explicitly enabled; use only on a trusted network")
		case cfg.GetTrustProxy():
			a.GetLogger().Warn("plaintext HTTP on a non-loopback listener in trusted-proxy mode; ensure the proxy terminates TLS and strips or overwrites forwarding headers")
		default:
			a.GetLogger().Warn("plaintext HTTP on a non-loopback listener; direct remote admin login is refused, use TLS or a TLS-terminating reverse proxy for remote access")
		}
	}

	select {
	case err := <-serveErr:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("serve: %w", err)
		}
		return nil
	case <-sigs:
	}

	a.GetLogger().Info("shutdown signal received")
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
	shutdownErr := server.Shutdown(shutdownCtx)
	shutdownCancel()
	if shutdownErr != nil {
		if err := server.Close(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			shutdownErr = errors.Join(shutdownErr, fmt.Errorf("close active HTTP connections: %w", err))
		}
	}

	workflowErr := a.ShutdownWorkflows(context.Background())
	if workflowErr != nil {
		workflowErr = fmt.Errorf("stop workflows: %w", workflowErr)
	}
	if shutdownErr != nil {
		shutdownErr = fmt.Errorf("stop HTTP server: %w", shutdownErr)
	}
	return errors.Join(shutdownErr, workflowErr)
}
