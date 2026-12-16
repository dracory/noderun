package noderunner_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
)

var productionSQLStatement = regexp.MustCompile(`(?i)^\s*(SELECT|INSERT|UPDATE|DELETE|CREATE|ALTER|DROP|TRUNCATE|TRIGGER|PRAGMA|BEGIN|COMMIT|ROLLBACK|WITH|REPLACE|VACUUM|RETURNING|ON\s+CONFLICT|FOR\s+UPDATE)\b`)

var productionSQLReceivers = map[string]bool{
	"sqlDB":   true,
	"rawDB":   true,
	"sqlConn": true,
	"sqlTx":   true,
}

var productionSQLCalls = map[string]bool{
	"Exec":            true,
	"ExecContext":     true,
	"Query":           true,
	"QueryContext":    true,
	"QueryRow":        true,
	"QueryRowContext": true,
	"Prepare":         true,
	"PrepareContext":  true,
}

var productionSQLImports = map[string]bool{
	"database/sql":                   true,
	"github.com/go-sql-driver/mysql": true,
	"github.com/lib/pq":              true,
	"modernc.org/sqlite":             true,
}

// TestProductionFilesDoNotUseRawSQL guards GOD's 2026-11-29 ruling:
// production persistence belongs behind neat/entitystore seams, not hand-written
// SQL or database/sql plumbing in noderunner.
func TestProductionFilesDoNotUseRawSQL(t *testing.T) {
	var files []string
	err := filepath.WalkDir(".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.IsDir() {
			switch entry.Name() {
			case ".git", "docs", "examples", "integration_tests", "testdata", "vendor":
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(path, ".go") && !strings.HasSuffix(path, "_test.go") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("list production files: %v", err)
	}

	for _, file := range files {
		fset := token.NewFileSet()
		parsed, err := parser.ParseFile(fset, file, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", file, err)
		}

		for _, imported := range parsed.Imports {
			path, err := strconv.Unquote(imported.Path.Value)
			if err != nil {
				t.Fatalf("unquote import in %s: %v", file, err)
			}
			if productionSQLImports[path] {
				t.Errorf("%s imports SQL package %q; production code must use neat/entitystore seams", file, path)
			}
		}

		ast.Inspect(parsed, func(node ast.Node) bool {
			switch node := node.(type) {
			case *ast.BasicLit:
				if node.Kind != token.STRING {
					return true
				}
				value, err := strconv.Unquote(node.Value)
				if err != nil {
					return true
				}
				if productionSQLStatement.MatchString(value) {
					t.Errorf("%s contains raw SQL statement literal %q", file, value)
				}
			case *ast.CallExpr:
				selector, ok := node.Fun.(*ast.SelectorExpr)
				if !ok || !productionSQLCalls[selector.Sel.Name] {
					return true
				}
				receiver, ok := selector.X.(*ast.Ident)
				if ok && productionSQLReceivers[receiver.Name] {
					t.Errorf("%s calls SQL method %s.%s; production code must use neat/entitystore seams", file, receiver.Name, selector.Sel.Name)
				}
			}
			return true
		})
	}
}
