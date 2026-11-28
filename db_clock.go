package noderunner

import (
	"database/sql"
	"fmt"
	"strings"
	"time"
)

// databaseClockProbe is the store's clock source. Production stores probe the
// database; focused tests can replace the probe to prove expiry decisions do
// not use the caller's clock.
type databaseClockProbe func() (time.Time, error)

// probeDatabaseClock reads the database's current timestamp through the
// driver. SELECT CURRENT_TIMESTAMP is valid SQL on SQLite, MySQL and
// PostgreSQL. The scanned representation is driver-dependent (time.Time,
// string, or []byte), so it is normalized below rather than scanned directly
// into time.Time.
func probeDatabaseClock(sqlDB *sql.DB) (time.Time, error) {
	if sqlDB == nil {
		return time.Time{}, fmt.Errorf("database clock probe: sqlDB is nil")
	}
	var raw any
	if err := sqlDB.QueryRow("SELECT CURRENT_TIMESTAMP").Scan(&raw); err != nil {
		return time.Time{}, err
	}
	return normalizeDatabaseClockValue(raw)
}

// readDatabaseClock uses probe when present (tests) and otherwise reads the
// live database clock. One call represents one drain or claim batch; callers
// reuse the returned value for every row in that batch.
func readDatabaseClock(sqlDB *sql.DB, probe databaseClockProbe) (time.Time, error) {
	if probe == nil {
		probe = func() (time.Time, error) { return probeDatabaseClock(sqlDB) }
	}
	now, err := probe()
	if err != nil {
		return time.Time{}, err
	}
	if now.IsZero() {
		return time.Time{}, fmt.Errorf("database clock probe returned zero time")
	}
	return now.UTC(), nil
}

func normalizeDatabaseClockValue(raw any) (time.Time, error) {
	switch value := raw.(type) {
	case time.Time:
		return value.UTC(), nil
	case string:
		return parseDatabaseClockText(value)
	case []byte:
		return parseDatabaseClockText(string(value))
	default:
		return time.Time{}, fmt.Errorf("unsupported database clock value type %T", raw)
	}
}

// parseDatabaseClockText accepts the canonical UTC text form used by SQLite
// and MySQL plus timezone-qualified forms produced when a PostgreSQL client or
// driver returns timestamp text instead of time.Time.
func parseDatabaseClockText(value string) (time.Time, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return time.Time{}, fmt.Errorf("database clock value is empty")
	}
	if parsed, ok := parsePortableSQLTime(value); ok {
		return parsed.UTC(), nil
	}
	for _, layout := range []string{
		"2006-01-02 15:04:05.999999999Z07:00",
		"2006-01-02 15:04:05.999999999Z07",
	} {
		if parsed, err := time.Parse(layout, value); err == nil {
			return parsed.UTC(), nil
		}
	}
	return time.Time{}, fmt.Errorf("unsupported database clock value %q", value)
}
