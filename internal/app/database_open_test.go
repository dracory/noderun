package app

import (
	"database/sql"
	"slices"
	"testing"
)

func TestDatabaseDriversRegistered(t *testing.T) {
	for _, driver := range []string{"sqlite", "libsql", "postgres", "mysql"} {
		if !slices.Contains(sql.Drivers(), driver) {
			t.Fatalf("SQL driver %q is not registered", driver)
		}
	}
}
