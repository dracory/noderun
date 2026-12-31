package app

import (
	"errors"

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

	opts := []neatdatabase.Option{}
	if cfg.GetAppDebug() {
		opts = append(opts, neatdatabase.WithDebug())
	}

	return neatdatabase.New(neatCfg, opts...)
}
