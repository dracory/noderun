package app

import (
	"context"
	"errors"
	"fmt"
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
