package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/crypto/bcrypt"
)

func TestVersionCommand(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"version"}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, stderr %s", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "noderun version 0.31.0") {
		t.Fatalf("unexpected version output %q", stdout.String())
	}
}

func TestResetPasswordCommandReadsPipedPassword(t *testing.T) {
	dir := t.TempDir()
	input, writer, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.WriteString("new-test-password\n"); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = input.Close() }()

	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"reset-password", "--data-dir", dir}, input, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("exit code = %d, stderr %s", code, stderr.String())
	}
	raw, err := os.ReadFile(filepath.Join(dir, "admin-password"))
	if err != nil {
		t.Fatal(err)
	}
	if err := bcrypt.CompareHashAndPassword(bytes.TrimSpace(raw), []byte("new-test-password")); err != nil {
		t.Fatalf("stored hash does not match password: %v", err)
	}
	if !strings.Contains(stdout.String(), "admin password updated") {
		t.Fatalf("unexpected stdout %q", stdout.String())
	}
}

func TestUnknownCommandIsUsageError(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"serve"}, nil, &stdout, &stderr)
	if code != 2 {
		t.Fatalf("exit code = %d, want 2", code)
	}
	if !strings.Contains(stderr.String(), "unknown command") {
		t.Fatalf("stderr = %q", stderr.String())
	}
}
