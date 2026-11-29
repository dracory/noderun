package noderunner

import (
	"database/sql"
	"fmt"
	"strings"
)

// neatSQLQueryable is the small subset of database/sql implemented by both
// *sql.DB and *sql.Tx. Insert helpers accept it so the same insert shape can run
// autocommitted or inside one processing-slice transaction.
type neatSQLQueryable interface {
	Exec(query string, args ...any) (sql.Result, error)
	QueryRow(query string, args ...any) *sql.Row
}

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
// otherwise not needed by the caller.
func neatSQLInsert(sqlDB neatSQLQueryable, driver, table string, columns []string, args []any) error {
	_, err := sqlDB.Exec(neatSQLInsertStatement(driver, table, columns), args...)
	return err
}

// neatSQLInsertReturningID executes an INSERT and returns the generated
// identity column. PostgreSQL uses an explicit RETURNING clause naming the
// real identity column; SQLite and MySQL report the same value through
// LastInsertId.
func neatSQLInsertReturningID(sqlDB neatSQLQueryable, driver, table string, columns []string, args []any, identityColumn string) (int64, error) {
	statement := neatSQLInsertStatement(driver, table, columns)
	if driver == "postgres" {
		var id int64
		if err := sqlDB.QueryRow(statement+" RETURNING "+identityColumn, args...).Scan(&id); err != nil {
			return 0, err
		}
		return id, nil
	}

	result, err := sqlDB.Exec(statement, args...)
	if err != nil {
		return 0, err
	}
	id, err := result.LastInsertId()
	if err != nil {
		return 0, err
	}
	return id, nil
}
