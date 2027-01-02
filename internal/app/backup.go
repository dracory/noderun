package app

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/dracory/noderun/internal/config"
)

// BackupResult describes one completed backup directory. The directory is a
// restorable data-dir for the default SQLite layout.
type BackupResult struct {
	Directory                  string
	DatabasePath               string
	LegacyCredentialsKeyPath   string
	LegacyCredentialsKeyCopied bool
}

// BackupDatabase creates an online-safe SQLite backup with VACUUM INTO.
// Server databases and remote Turso/libsql databases are deliberately out of
// scope because their consistent backup mechanisms are driver-specific.
func BackupDatabase(cfg config.ConfigInterface, outParent string) (*BackupResult, error) {
	if cfg == nil {
		return nil, errors.New("backup: cfg is nil")
	}
	conn := cfg.GetDatabaseConnectionByName(cfg.GetDatabaseDefaultConnection())
	if conn == nil {
		return nil, errors.New("backup: default database connection is not configured")
	}
	driver := strings.ToLower(strings.TrimSpace(conn.GetDriver()))
	if driver != "sqlite" {
		return nil, fmt.Errorf("backup supports only the sqlite driver; configured driver %q requires the database vendor's native dump or snapshot tooling", driver)
	}
	sourcePath := sqliteLikeFilePath(conn)
	if sourcePath == "" {
		return nil, errors.New("backup requires a file-backed SQLite database; in-memory databases have no restorable file state")
	}
	if info, err := os.Stat(sourcePath); err != nil {
		return nil, fmt.Errorf("backup source database: %w", err)
	} else if info.IsDir() {
		return nil, fmt.Errorf("backup source database %q is a directory", sourcePath)
	}

	if outParent == "" {
		outParent = filepath.Join(cfg.GetDataDir(), "backups")
	}
	if err := os.MkdirAll(outParent, 0o700); err != nil {
		return nil, fmt.Errorf("create backup parent directory: %w", err)
	}
	targetDir, err := newBackupDirectory(outParent)
	if err != nil {
		return nil, err
	}
	completed := false
	defer func() {
		if !completed {
			_ = os.RemoveAll(targetDir)
		}
	}()

	neatDB, err := databaseOpen(cfg)
	if err != nil {
		return nil, fmt.Errorf("open source database: %w", err)
	}
	db, err := neatDB.DB()
	if err != nil {
		_ = neatDB.Close()
		return nil, fmt.Errorf("source database handle: %w", err)
	}
	targetDBPath := filepath.Join(targetDir, "noderun.db")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	_, vacuumErr := db.ExecContext(ctx, "VACUUM INTO ?", targetDBPath)
	cancel()
	closeErr := neatDB.Close()
	if vacuumErr != nil {
		return nil, fmt.Errorf("copy database with VACUUM INTO: %w", vacuumErr)
	}
	if closeErr != nil {
		return nil, fmt.Errorf("close source database: %w", closeErr)
	}
	if err := os.Chmod(targetDBPath, 0o600); err != nil {
		return nil, fmt.Errorf("secure backup database permissions: %w", err)
	}
	if err := verifySQLiteBackup(targetDBPath); err != nil {
		return nil, err
	}

	result := &BackupResult{
		Directory:    targetDir,
		DatabasePath: targetDBPath,
	}
	legacyKeyPath := filepath.Join(cfg.GetDataDir(), "credentials.key")
	if info, err := os.Stat(legacyKeyPath); err == nil && !info.IsDir() {
		copiedPath := filepath.Join(targetDir, "credentials.key")
		if err := copyOwnerOnlyFile(legacyKeyPath, copiedPath); err != nil {
			return nil, fmt.Errorf("copy legacy credentials key: %w", err)
		}
		result.LegacyCredentialsKeyPath = copiedPath
		result.LegacyCredentialsKeyCopied = true
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("inspect legacy credentials key: %w", err)
	}
	completed = true
	return result, nil
}

func newBackupDirectory(parent string) (string, error) {
	stamp := time.Now().UTC().Format("20060102-150405")
	for i := 0; i < 100; i++ {
		name := "noderun-backup-" + stamp
		if i > 0 {
			name = fmt.Sprintf("%s-%02d", name, i)
		}
		path := filepath.Join(parent, name)
		if err := os.Mkdir(path, 0o700); err == nil {
			return path, nil
		} else if !errors.Is(err, os.ErrExist) {
			return "", fmt.Errorf("create timestamped backup directory: %w", err)
		}
	}
	return "", errors.New("create timestamped backup directory: too many name collisions")
}

func verifySQLiteBackup(path string) error {
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return fmt.Errorf("open backup database for verification: %w", err)
	}
	defer func() { _ = db.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var integrity string
	if err := db.QueryRowContext(ctx, "PRAGMA integrity_check").Scan(&integrity); err != nil {
		return fmt.Errorf("verify backup database integrity: %w", err)
	}
	if integrity != "ok" {
		return fmt.Errorf("backup database integrity check returned %q", integrity)
	}
	return nil
}

func copyOwnerOnlyFile(source, target string) error {
	in, err := os.Open(source)
	if err != nil {
		return err
	}
	defer func() { _ = in.Close() }()
	out, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		_ = out.Close()
		return err
	}
	if err := out.Chmod(0o600); err != nil {
		_ = out.Close()
		return err
	}
	return out.Close()
}
