package noderunner

import (
	"database/sql"
	"errors"
	"strings"
	"time"
)

// portableSQLTimeFormat is the UTC text layout already stored by the durable
// inbox and lease tables. Expiry decisions are made in Go: SQL datetime types
// and CURRENT_TIMESTAMP representations differ across SQLite, PostgreSQL and
// MySQL, while this fixed-width UTC text form round-trips unchanged through
// the existing string columns.
const portableSQLTimeFormat = "2006-01-02 15:04:05"

func formatPortableSQLTime(value time.Time) string {
	return value.UTC().Format(portableSQLTimeFormat)
}

// formatPortableSQLProbeTime renders the probed database clock for the inbox
// scan prefilter. The fixed fractional suffix makes the probe sort after a
// canonical store-written expiry in the same second, so for the table's write
// format the SQL prefilter remains a conservative superset of the authoritative
// Go expiry check even at a one-second boundary.
func formatPortableSQLProbeTime(value time.Time) string {
	return value.UTC().Format("2006-01-02 15:04:05.000000000")
}

// parsePortableSQLTime reads the stored UTC text form. It also accepts
// fractional seconds and RFC3339 values so rows written by compatible builds
// or operators remain interpretable.
func parsePortableSQLTime(value string) (time.Time, bool) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{
		"2006-01-02 15:04:05.999999999",
		portableSQLTimeFormat,
		time.RFC3339Nano,
		time.RFC3339,
	} {
		if parsed, err := time.Parse(layout, value); err == nil {
			return parsed.UTC(), true
		}
	}
	return time.Time{}, false
}

// portableSQLTimeExpired reports whether value is at or before now. Empty
// values are not expired; corrupt non-empty values fail closed and are treated
// as expired so they cannot hold a row hostage forever.
func portableSQLTimeExpired(value string, now time.Time) bool {
	if strings.TrimSpace(value) == "" {
		return false
	}
	expires, ok := parsePortableSQLTime(value)
	if !ok {
		return true
	}
	return !expires.After(now.UTC())
}

// isNeatNotFound reports whether err represents a missing record.
func isNeatNotFound(err error) bool {
	return errors.Is(err, sql.ErrNoRows) || err != nil && strings.Contains(err.Error(), "record not found")
}
