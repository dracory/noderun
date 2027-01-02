package main

import (
	"errors"
	"flag"
	"fmt"
	"io"

	"github.com/dracory/noderun/internal/app"
	"github.com/dracory/noderun/internal/config"
)

func runBackup(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("backup", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDir := fs.String("data-dir", "", "data directory")
	out := fs.String("out", "", "backup parent directory")
	if err := parseInterspersedFlags(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 {
		_, _ = fmt.Fprintln(stderr, "backup does not accept positional arguments")
		return 2
	}

	cfg, err := config.NewFromEnv(config.Overrides{DataDir: *dataDir})
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun backup: load config:", err)
		return 1
	}
	result, err := app.BackupDatabase(cfg, *out)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun backup:", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "backup created: %s\n", result.Directory)
	_, _ = fmt.Fprintf(stdout, "database copy: %s\n", result.DatabasePath)
	if result.LegacyCredentialsKeyCopied {
		_, _ = fmt.Fprintln(stdout, "legacy credentials.key copied")
	} else {
		_, _ = fmt.Fprintln(stdout, "legacy credentials.key: none")
	}
	_, _ = fmt.Fprintln(stdout, "warning: environment configuration, including NODERUN_CREDENTIALS_KEY and NODERUN_CREDENTIALS_KEYRING, is not inside the database backup; preserve it separately")
	return 0
}
