package main

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/dracory/noderun/internal/app"
	"github.com/dracory/noderun/internal/config"
	"github.com/dracory/nodestore"
)

func writeTransferTestFlow(t *testing.T, dir string) string {
	t.Helper()
	flow := `[
		{"id":"tab1","type":"tab","label":"Main"},
		{"id":"inj","type":"inject","z":"tab1","name":"start","payload":"1","payloadType":"num","wires":[["dbg","mystery"]]},
		{"id":"dbg","type":"debug","z":"tab1","name":"out","active":true,"wires":[]},
		{"id":"mystery","type":"no-such-node","z":"tab1","name":"future node","wires":[]},
		{"id":"broker","type":"mqtt-broker","broker":"localhost","port":"1883","user":"service","password":"plain-test-secret"}
	]`
	path := filepath.Join(dir, "flows.json")
	if err := os.WriteFile(path, []byte(flow), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestImportExportRoundTripAndReports(t *testing.T) {
	dataDir := t.TempDir()
	inputPath := writeTransferTestFlow(t, t.TempDir())
	configureRotationTestEnv(t, dataDir, filepath.Join(dataDir, "noderun.db"), hex.EncodeToString(rotationTestKey(41)))

	var importStdout, importStderr bytes.Buffer
	importCode := runCLI([]string{
		"import", inputPath,
		"--name", "Migrated Flow",
		"--deploy",
		"--data-dir", dataDir,
	}, nil, &importStdout, &importStderr)
	if importCode != 0 {
		t.Fatalf("import exit = %d, stdout %q stderr %q", importCode, importStdout.String(), importStderr.String())
	}
	for _, want := range []string{
		"imported workflow \"Migrated Flow\"",
		"deployed=true",
		"inject: 1",
		"debug: 1",
		"mqttBroker: 1",
		"unknown node types:",
		"no-such-node: 1",
		"scrubbed credential fields:",
		"mqttBroker.password: 1",
		"mqttBroker.user: 1",
	} {
		if !strings.Contains(importStdout.String(), want) {
			t.Fatalf("import stdout missing %q: %q", want, importStdout.String())
		}
	}
	if strings.Contains(importStdout.String(), "plain-test-secret") {
		t.Fatal("import output leaked a credential value")
	}

	cfg, err := config.NewFromEnv(config.Overrides{DataDir: dataDir})
	if err != nil {
		t.Fatal(err)
	}
	store, closeStore, err := app.OpenNodeStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	workflow, err := store.WorkflowFindByName(context.Background(), "Migrated Flow")
	if err != nil {
		t.Fatal(err)
	}
	if workflow == nil {
		_ = closeStore()
		t.Fatal("imported workflow not found")
	}
	if !workflow.GetDeployed() {
		_ = closeStore()
		t.Fatal("imported workflow was not marked deployed")
	}
	for _, node := range workflow.GetNodes() {
		if node.GetType() == "mqttBroker" {
			if _, present := node.GetData()["password"]; present {
				_ = closeStore()
				t.Fatal("plaintext credential field survived import")
			}
		}
	}
	if err := closeStore(); err != nil {
		t.Fatal(err)
	}

	exportPath := filepath.Join(t.TempDir(), "exported.json")
	var exportStdout, exportStderr bytes.Buffer
	exportCode := runCLI([]string{"export", "Migrated Flow", "-o", exportPath, "--data-dir", dataDir}, nil, &exportStdout, &exportStderr)
	if exportCode != 0 {
		t.Fatalf("export exit = %d, stdout %q stderr %q", exportCode, exportStdout.String(), exportStderr.String())
	}
	if !strings.Contains(exportStdout.String(), "exported workflow") || !strings.Contains(exportStdout.String(), "credential fields are stripped") {
		t.Fatalf("unexpected export stdout %q", exportStdout.String())
	}
	info, err := os.Stat(exportPath)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("export mode = %o, want 600", info.Mode().Perm())
	}
	raw, err := os.ReadFile(exportPath)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(raw, []byte("plain-test-secret")) || bytes.Contains(raw, []byte("service")) {
		t.Fatal("export contains credential material")
	}
	var items []map[string]any
	if err := json.Unmarshal(raw, &items); err != nil {
		t.Fatalf("exported JSON invalid: %v", err)
	}
	types := map[string]int{}
	for _, item := range items {
		typ, _ := item["type"].(string)
		types[typ]++
	}
	for want := range map[string]int{"tab": 1, "inject": 1, "debug": 1, "no-such-node": 1, "mqtt-broker": 1} {
		if types[want] != 1 {
			t.Fatalf("exported type %q count = %d, want 1; types %#v", want, types[want], types)
		}
	}
	reimported, err := nodestore.ImportNodeRED(raw)
	if err != nil {
		t.Fatalf("exported flow does not re-import: %v", err)
	}
	nodes, edges, _ := workflowShapeCounts(reimported)
	if nodes != 4 || edges != 2 {
		t.Fatalf("round-trip shape nodes=%d edges=%d, want nodes=4 edges=2", nodes, edges)
	}
}

func TestImportDefaultsToDraft(t *testing.T) {
	dataDir := t.TempDir()
	inputPath := writeTransferTestFlow(t, t.TempDir())
	configureRotationTestEnv(t, dataDir, filepath.Join(dataDir, "noderun.db"), hex.EncodeToString(rotationTestKey(42)))
	var stdout, stderr bytes.Buffer
	code := runCLI([]string{"import", inputPath, "--data-dir", dataDir}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("import exit = %d, stderr %q", code, stderr.String())
	}
	if !strings.Contains(stdout.String(), "deployed=false") {
		t.Fatalf("import did not default to draft: %q", stdout.String())
	}
}

func TestTransferCommandUsageValidation(t *testing.T) {
	for _, args := range [][]string{
		{"import"},
		{"export"},
		{"backup", "unexpected"},
	} {
		var stdout, stderr bytes.Buffer
		if code := runCLI(args, nil, &stdout, &stderr); code != 2 {
			t.Fatalf("runCLI(%v) exit = %d, want 2", args, code)
		}
	}
}
