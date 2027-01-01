package app

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dracory/noderun/internal/config"

	neatdatabase "github.com/dracory/neat/database"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/lib/pq"
	_ "github.com/tursodatabase/libsql-client-go/libsql"
	_ "modernc.org/sqlite"
)

func databaseOpen(cfg config.ConfigInterface) (*neatdatabase.Database, error) {
	if cfg == nil {
		return nil, errors.New("databaseOpen: cfg is nil")
	}
	if err := prepareDatabaseFilesystem(cfg); err != nil {
		return nil, err
	}

	neatCfg := config.DatabaseNeatConfig(cfg)

	opts := []neatdatabase.Option{neatdatabase.SkipPing()}
	if cfg.GetAppDebug() {
		opts = append(opts, neatdatabase.WithDebug())
	}

	neatDB, err := neatdatabase.New(neatCfg, opts...)
	if err != nil {
		return nil, err
	}
	db, err := neatDB.DB()
	if err != nil {
		_ = neatDB.Close()
		return nil, fmt.Errorf("database handle: %w", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		_ = neatDB.Close()
		return nil, fmt.Errorf("database ping: %w", err)
	}
	if _, err := db.ExecContext(ctx, "SELECT 1"); err != nil {
		_ = neatDB.Close()
		return nil, fmt.Errorf("database startup probe: %w", err)
	}
	return neatDB, nil
}

// prepareDatabaseFilesystem creates only the parent directory needed by a
// file-backed SQLite-like database. Server databases, in-memory databases,
// and remote libsql endpoints do not cause local filesystem writes.
func prepareDatabaseFilesystem(cfg config.ConfigInterface) error {
	conn := cfg.GetDatabaseConnectionByName(cfg.GetDatabaseDefaultConnection())
	path := sqliteLikeFilePath(conn)
	if path == "" {
		return nil
	}
	dir := filepath.Dir(path)
	if dir == "" || dir == "." {
		return nil
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create database directory: %w", err)
	}
	return nil
}

func sqliteLikeFilePath(conn config.DatabaseConnectionConfigInterface) string {
	if conn == nil {
		return ""
	}
	driver := strings.ToLower(strings.TrimSpace(conn.GetDriver()))
	if driver != "sqlite" && driver != "turso" {
		return ""
	}
	source := strings.TrimSpace(conn.GetDatabase())
	if dsn := strings.TrimSpace(conn.GetDSN()); dsn != "" {
		source = dsn
	}
	if source == "" {
		return ""
	}
	lower := strings.ToLower(source)
	if source == ":memory:" || strings.Contains(lower, "mode=memory") || strings.Contains(lower, ":memory:") {
		return ""
	}
	if driver == "turso" && (strings.HasPrefix(lower, "libsql://") || strings.HasPrefix(lower, "https://") || strings.HasPrefix(lower, "wss://")) {
		return ""
	}
	if strings.HasPrefix(lower, "file:") {
		source = source[len("file:"):]
		if cut := strings.IndexAny(source, "?#"); cut >= 0 {
			source = source[:cut]
		}
	}
	if source == "" || strings.Contains(source, "://") {
		return ""
	}
	return source
}
