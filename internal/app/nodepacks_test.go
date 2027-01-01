package app_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dracory/noderun/internal/app"
	"github.com/dracory/noderun/internal/routes"

	"github.com/dracory/nodebase"
	"github.com/dracory/noderunner"
	"github.com/dracory/nodestore"
)

var contribNodeTypes = []string{
	"digest",
	"feedparse",
	"mysql",
	"MySQLdatabase",
	"sqlstring-format",
}

func TestContribNodeTypesRegistered(t *testing.T) {
	for _, typeID := range contribNodeTypes {
		if _, ok := nodebase.RegisteredNode(typeID); !ok {
			t.Errorf("contrib node type %q is not registered", typeID)
		}
	}
}

func TestContribNodeWorkflowDeploys(t *testing.T) {
	workflow := nodestore.NewWorkflow("contrib digest deploy").SetID("contrib-digest-deploy")
	workflow.AddNode(nodestore.NewNode("digest", "digest").SetData(map[string]any{
		"algorithm": "SHA256",
	}))

	engine := noderunner.NewWorkflowEngine()
	runID, err := engine.DeployWorkflow(context.Background(), workflow, nodestore.NewMessage())
	if err != nil {
		t.Fatalf("DeployWorkflow with digest contrib node failed: %v", err)
	}
	if runID == "" {
		t.Fatal("DeployWorkflow returned an empty run ID")
	}
	if err := engine.StopWorkflow(workflow.GetID()); err != nil {
		t.Fatalf("StopWorkflow failed: %v", err)
	}
}

func TestNodeTypeAPIIncludesContribTypes(t *testing.T) {
	application, err := app.New(integrationConfig(t))
	if err != nil {
		t.Fatalf("app.New failed: %v", err)
	}
	defer func() { _ = application.Close() }()

	server := httptest.NewServer(routes.Router(application))
	defer server.Close()

	request, err := http.NewRequest(http.MethodPost, server.URL+"/api/node-fetch-all", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("NewRequest failed: %v", err)
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := authenticatedClient(t, server).Do(request)
	if err != nil {
		t.Fatalf("POST /api/node-fetch-all failed: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read response failed: %v", err)
	}
	if response.StatusCode != http.StatusOK {
		t.Fatalf("POST /api/node-fetch-all status = %d, body %s", response.StatusCode, body)
	}

	var envelope struct {
		Status  string `json:"status"`
		Message string `json:"message"`
		Data    struct {
			NodeTypes []struct {
				Type string `json:"type"`
			} `json:"node_types"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &envelope); err != nil {
		t.Fatalf("decode node type response failed: %v; body %s", err, body)
	}
	if envelope.Status != "success" {
		t.Fatalf("node type API status = %q message = %q", envelope.Status, envelope.Message)
	}

	registered := make(map[string]bool, len(envelope.Data.NodeTypes))
	for _, nodeType := range envelope.Data.NodeTypes {
		registered[nodeType.Type] = true
	}
	for _, typeID := range contribNodeTypes {
		if !registered[typeID] {
			t.Errorf("node type API does not expose contrib type %q", typeID)
		}
	}
}
