// Package app wires NodeRun's dependencies together.
package app

import (
	"context"
	"database/sql"
	"log/slog"

	"github.com/dracory/noderun/internal/auth"
	"github.com/dracory/noderun/internal/config"

	neatdatabase "github.com/dracory/neat/database"
	"github.com/dracory/nodeadmin"
	"github.com/dracory/noderunner"
	"github.com/dracory/nodestore"
)

// AppInterface is the application dependency container.
type AppInterface interface {
	Close() error
	ShutdownWorkflows(ctx context.Context) error

	GetLogger() *slog.Logger
	SetLogger(l *slog.Logger)

	GetConfig() config.ConfigInterface
	SetConfig(c config.ConfigInterface)

	GetDatabase() *sql.DB
	SetDatabase(db *sql.DB)

	GetNeatDatabase() *neatdatabase.Database
	SetNeatDatabase(db *neatdatabase.Database)

	GetNodeStore() nodestore.StoreInterface
	GetWorkflowEngine() *noderunner.WorkflowEngine
	GetNodeAdmin() nodeadmin.Interface
	GetAuthManager() *auth.Manager
}
