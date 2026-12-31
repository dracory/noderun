package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/dracory/noderun/internal/app"
	"github.com/dracory/noderun/internal/config"
	"github.com/dracory/noderun/internal/routes"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "noderun:", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.NewFromEnv()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	address := net.JoinHostPort(cfg.GetAppHost(), cfg.GetAppPort())
	listener, err := net.Listen("tcp", address)
	if err != nil {
		return fmt.Errorf("listen on %s: %w", address, err)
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
	}
	serveErr := make(chan error, 1)
	go func() {
		serveErr <- server.Serve(listener)
	}()

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigs)

	a.GetLogger().Info("noderun started", "version", config.Version, "url", cfg.GetAppUrl(), "listen", listener.Addr().String())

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
