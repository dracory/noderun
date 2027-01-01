package main

import (
	"bufio"
	"context"
	"crypto/tls"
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
		case "reset-password":
			return runResetPassword(args[1:], stdin, stdout, stderr)
		case "migrate-database":
			return runMigrateDatabase(args[1:], stdout, stderr)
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
  noderun reset-password [--data-dir DIR]
  noderun migrate-database [--data-dir DIR]

With no configuration, noderun serves the admin on 127.0.0.1:8080 using SQLite
in the operating system's per-user data directory.
`)
}

func resolveDataDir(flagValue string) string {
	dracoryenv.Load(".env")
	if flagValue != "" {
		return flagValue
	}
	if os.Getenv(config.KEY_DATA_DIR) != "" {
		return dracoryenv.GetString(config.KEY_DATA_DIR)
	}
	return config.DefaultDataDir()
}

func runResetPassword(args []string, stdin *os.File, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("reset-password", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDirFlag := fs.String("data-dir", "", "data directory")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		_, _ = fmt.Fprintf(stderr, "reset-password does not accept positional arguments\n")
		return 2
	}
	password, err := readNewPassword(stdin, stderr)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun reset-password:", err)
		return 1
	}
	dataDir := resolveDataDir(*dataDirFlag)
	if strings.TrimSpace(dracoryenv.GetString(config.KEY_ADMIN_PASSWORD_HASH)) != "" {
		_, _ = fmt.Fprintln(stderr, "noderun reset-password: NODERUN_ADMIN_PASSWORD_HASH overrides the password file; remove or update that environment value instead")
		return 1
	}
	if err := auth.ResetPasswordInDataDir(dataDir, password); err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun reset-password:", err)
		return 1
	}
	_, _ = fmt.Fprintln(stdout, "admin password updated; restart NodeRun for the new password to take effect")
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
	cfg, err := config.NewFromEnv(config.Overrides{DataDir: resolveDataDir(*dataDirFlag)})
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

	server := &http.Server{
		Handler:           routes.CleanDuplicateSlashes(routes.Router(a)),
		ReadHeaderTimeout: 5 * time.Second,
		TLSConfig:         tlsConfig,
	}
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
		a.GetLogger().Warn("plaintext HTTP on a non-loopback listener; use TLS or a TLS-terminating reverse proxy for remote access")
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
