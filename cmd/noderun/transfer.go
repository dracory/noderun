package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"

	"github.com/dracory/nodebase"
	"github.com/dracory/noderun/internal/app"
	"github.com/dracory/noderun/internal/config"
	"github.com/dracory/nodestore"
)

const componentDefinitionNodeType = "component"

func runImport(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("import", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDir := fs.String("data-dir", "", "data directory")
	name := fs.String("name", "", "workflow name")
	deploy := fs.Bool("deploy", false, "mark the imported workflow as deployed")
	if err := parseInterspersedFlags(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 1 {
		_, _ = fmt.Fprintln(stderr, "import requires exactly one Node-RED flow JSON file")
		return 2
	}

	raw, err := os.ReadFile(fs.Arg(0))
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun import: read flow JSON:", err)
		return 1
	}
	workflow, err := nodestore.ImportNodeRED(raw)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun import:", err)
		return 1
	}
	if *name != "" {
		workflow.SetName(*name)
	}
	workflow.SetDeployed(*deploy)
	scrubbed := scrubWorkflowCredentials(workflow)

	cfg, err := config.NewFromEnv(config.Overrides{DataDir: *dataDir})
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun import: load config:", err)
		return 1
	}
	store, closeStore, err := app.OpenNodeStore(cfg)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun import:", err)
		return 1
	}
	defer func() { _ = closeStore() }()
	if err := store.WorkflowCreate(context.Background(), workflow); err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun import: store workflow:", err)
		return 1
	}

	nodeCount, edgeCount, typeCounts := workflowShapeCounts(workflow)
	_, _ = fmt.Fprintf(stdout, "imported workflow %q (%s): nodes=%d edges=%d deployed=%t\n", workflow.GetName(), workflow.GetID(), nodeCount, edgeCount, workflow.GetDeployed())
	printTypeCounts(stdout, typeCounts)
	printUnknownTypes(stdout, typeCounts)
	printScrubbedCredentials(stdout, scrubbed)
	return 0
}

func runExport(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("export", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dataDir := fs.String("data-dir", "", "data directory")
	out := fs.String("o", "", "output file")
	outLong := fs.String("out", "", "output file")
	if err := parseInterspersedFlags(fs, args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	outputPath := *out
	if outputPath == "" {
		outputPath = *outLong
	}
	if fs.NArg() != 1 || outputPath == "" {
		_, _ = fmt.Fprintln(stderr, "export requires exactly one workflow id or name and -o FILE")
		return 2
	}

	workflow, closeStore, err := openCLIWorkflow(*dataDir, fs.Arg(0))
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun export:", err)
		return 1
	}
	defer func() { _ = closeStore() }()
	raw, err := nodestore.ExportNodeRED(workflow)
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun export:", err)
		return 1
	}
	if err := writeOwnerOnlyFile(outputPath, raw); err != nil {
		_, _ = fmt.Fprintln(stderr, "noderun export:", err)
		return 1
	}
	_, _ = fmt.Fprintf(stdout, "exported workflow %q (%s) to %s: nodes=%d edges=%d\n", workflow.GetName(), workflow.GetID(), outputPath, len(workflow.GetNodes()), len(workflow.GetEdges()))
	_, _ = fmt.Fprintln(stdout, "credential fields are stripped from Node-RED exports")
	return 0
}

func writeOwnerOnlyFile(path string, contents []byte) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("write output file: %w", err)
	}
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		return fmt.Errorf("secure output file permissions: %w", err)
	}
	if _, err := file.Write(contents); err != nil {
		_ = file.Close()
		return fmt.Errorf("write output file: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close output file: %w", err)
	}
	return nil
}

func scrubWorkflowCredentials(workflow nodestore.WorkflowInterface) map[string]int {
	scrubbed := map[string]int{}
	for _, node := range workflow.GetNodes() {
		scrubCredentialData(node.GetType(), node.GetData(), scrubbed)
		if node.GetType() != componentDefinitionNodeType {
			continue
		}
		for _, rawInner := range interfaceSlice(node.GetData()["nodes"]) {
			inner, ok := rawInner.(map[string]any)
			if !ok {
				continue
			}
			innerType, _ := inner["type"].(string)
			innerData, _ := inner["data"].(map[string]any)
			scrubCredentialData(innerType, innerData, scrubbed)
		}
	}
	return scrubbed
}

func scrubCredentialData(nodeType string, data map[string]any, scrubbed map[string]int) {
	if data == nil {
		return
	}
	for _, key := range nodestore.CredentialKeys(nodeType) {
		value, present := data[key]
		if !present {
			continue
		}
		delete(data, key)
		if text, ok := value.(string); !ok || text == "" {
			continue
		}
		scrubbed[nodeType+"."+key]++
	}
}

func workflowShapeCounts(workflow nodestore.WorkflowInterface) (nodes, edges int, types map[string]int) {
	types = map[string]int{}
	for _, node := range workflow.GetNodes() {
		nodes++
		types[node.GetType()]++
		if node.GetType() != componentDefinitionNodeType {
			continue
		}
		for _, rawInner := range interfaceSlice(node.GetData()["nodes"]) {
			inner, ok := rawInner.(map[string]any)
			if !ok {
				continue
			}
			nodes++
			if innerType, _ := inner["type"].(string); innerType != "" {
				types[innerType]++
			}
		}
		edges += len(interfaceSlice(node.GetData()["edges"]))
	}
	return nodes, edges + len(workflow.GetEdges()), types
}

func interfaceSlice(value any) []any {
	items, _ := value.([]any)
	return items
}

func printTypeCounts(w io.Writer, counts map[string]int) {
	keys := sortedStringKeys(counts)
	_, _ = fmt.Fprintln(w, "node types:")
	for _, key := range keys {
		_, _ = fmt.Fprintf(w, "  %s: %d\n", key, counts[key])
	}
}

func printUnknownTypes(w io.Writer, counts map[string]int) {
	unknown := []string{}
	for typ := range counts {
		if typ == componentDefinitionNodeType || nodestore.IsComponentInstance(typ) {
			continue
		}
		if _, ok := nodebase.RegisteredNode(typ); !ok {
			unknown = append(unknown, typ)
		}
	}
	if len(unknown) == 0 {
		_, _ = fmt.Fprintln(w, "unknown node types: none")
		return
	}
	sort.Strings(unknown)
	_, _ = fmt.Fprintln(w, "unknown node types:")
	for _, typ := range unknown {
		_, _ = fmt.Fprintf(w, "  %s: %d\n", typ, counts[typ])
	}
}

func printScrubbedCredentials(w io.Writer, scrubbed map[string]int) {
	if len(scrubbed) == 0 {
		_, _ = fmt.Fprintln(w, "scrubbed credential fields: none")
		return
	}
	_, _ = fmt.Fprintln(w, "scrubbed credential fields:")
	for _, key := range sortedStringKeys(scrubbed) {
		_, _ = fmt.Fprintf(w, "  %s: %d\n", key, scrubbed[key])
	}
}

func sortedStringKeys(values map[string]int) []string {
	keys := make([]string, 0, len(values))
	for key := range values {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}
