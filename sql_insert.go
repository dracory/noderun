package noderunner

import (
	"database/sql"
	"fmt"
	"strings"
)

// neatSQLPlaceholder returns the positional placeholder used by the SQL
// driver. The stores in this module support the same client-server and SQLite
// dialects as their integration tests; the fallback is the SQLite/MySQL
// question-mark form.
func neatSQLPlaceholder(driver string, index int) string {
	switch driver {
	case "postgres":
		return fmt.Sprintf("$%d", index)
	case "sqlserver":
		return fmt.Sprintf("@p%d", index)
	case "oracle":
		return fmt.Sprintf(":%d", index)
	default:
		return "?"
	}
}

// neatSQLInsertStatement builds an INSERT statement from fixed internal table
// and column names. These identifiers are never user input.
func neatSQLInsertStatement(driver, table string, columns []string) string {
	placeholders := make([]string, len(columns))
	for i := range columns {
		placeholders[i] = neatSQLPlaceholder(driver, i+1)
	}
	return fmt.Sprintf(
		"INSERT INTO %s (%s) VALUES (%s)",
		table,
		strings.Join(columns, ", "),
		strings.Join(placeholders, ", "),
	)
}

// neatSQLInsert executes an INSERT for rows whose primary key is natural or
// otherwise not needed by the caller. It remains only for the lease tables:
// node_workflow_leases and node_runners have natural primary keys and no id
// column, so they cannot go through neat's Create — on PostgreSQL that path
// appends RETURNING id for every non-string-id model.
func neatSQLInsert(sqlDB *sql.DB, driver, table string, columns []string, args []any) error {
	_, err := sqlDB.Exec(neatSQLInsertStatement(driver, table, columns), args...)
	return err
}
