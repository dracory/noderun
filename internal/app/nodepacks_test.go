package app_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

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

func TestImportedWholeFeedReachesDownstreamNode(t *testing.T) {
	feedServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/rss+xml")
		_, _ = w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel>
<title>Integration Feed</title><link>https://example.com/</link><description>Feed description</description>
<item><guid>item-1</guid><title>First item</title><link>https://example.com/first</link><description>First summary</description><pubDate>Mon, 02 Jan 2006 15:04:05 GMT</pubDate></item>
</channel></rss>`))
	}))
	defer feedServer.Close()

	flowJSON := fmt.Sprintf(`[
		{"id":"tab1","type":"tab","label":"Feed"},
		{"id":"feed1","type":"feedparse","z":"tab1","url":%q,"interval":1440,"ignorefirst":false,"sendarray":true,"wires":[["debug1"]]},
		{"id":"debug1","type":"debug","z":"tab1","active":true,"tosidebar":true,"console":false,"complete":"true","statusVal":"","wires":[]}
	]`, feedServer.URL+"/feed.xml")
	workflow, err := nodestore.ImportNodeRED([]byte(flowJSON))
	if err != nil {
		t.Fatalf("ImportNodeRED failed: %v", err)
	}
	debugID := ""
	for _, node := range workflow.GetNodes() {
		if node.GetType() == "debug" {
			debugID = node.GetID()
		}
	}
	if debugID == "" {
		t.Fatal("imported workflow missing debug node")
	}

	engine := noderunner.NewWorkflowEngine()
	if _, err := engine.DeployWorkflow(context.Background(), workflow, nodestore.NewMessage()); err != nil {
		t.Fatalf("DeployWorkflow failed: %v", err)
	}
	defer func() { _ = engine.StopWorkflow(workflow.GetID()) }()

	var debugJSON string
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) && debugJSON == "" {
		_, _, events, _ := engine.GetWorkflowSnapshot(workflow.GetID(), 0)
		for _, event := range events {
			if event.NodeID == debugID && event.Level == "debug" {
				debugJSON = event.Message
				break
			}
		}
		if debugJSON == "" {
			time.Sleep(50 * time.Millisecond)
		}
	}
	if debugJSON == "" {
		t.Fatal("downstream debug node never observed the whole-feed message")
	}

	var message struct {
		Payload  any            `json:"payload"`
		Metadata map[string]any `json:"metadata"`
	}
	if err := json.Unmarshal([]byte(debugJSON), &message); err != nil {
		t.Fatalf("debug message is not a serialized message: %v; %s", err, debugJSON)
	}
	if message.Payload != nil {
		t.Fatalf("whole-feed payload = %#v, want nil like the contrib message", message.Payload)
	}
	meta, ok := message.Metadata["meta"].(map[string]any)
	if !ok || meta["type"] != "rss" {
		t.Fatalf("whole-feed metadata missing rss meta: %#v", message.Metadata["meta"])
	}
	if message.Metadata["title"] != "Integration Feed" {
		t.Fatalf("whole-feed title = %#v", message.Metadata["title"])
	}
	items, ok := message.Metadata["items"].([]any)
	if !ok || len(items) != 1 {
		t.Fatalf("whole-feed items = %#v", message.Metadata["items"])
	}
	item, ok := items[0].(map[string]any)
	if !ok || item["id"] != "item-1" || item["title"] != "First item" || item["description"] != "First summary" {
		t.Fatalf("whole-feed item mismatch: %#v", items[0])
	}
}

func TestImportedSubflowSharedMySQLReferenceSurvivesExpansion(t *testing.T) {
	flowJSON := `[
		{"id":"tab1","type":"tab","label":"Main"},
		{"id":"cfgShared","type":"MySQLdatabase","host":"db.example.com","port":"3306","db":"app"},
		{"id":"defShared","type":"subflow","name":"Query","in":[],"out":[],"env":[]},
		{"id":"queryInner","type":"mysql","z":"defShared","mydb":"cfgShared","wires":[[]]},
		{"id":"inst","type":"subflow:defShared","z":"tab1","wires":[[]]}
	]`
	workflow, err := nodestore.ImportNodeRED([]byte(flowJSON))
	if err != nil {
		t.Fatalf("ImportNodeRED failed: %v", err)
	}

	configID := ""
	for _, node := range workflow.GetNodes() {
		if node.GetType() == "MySQLdatabase" {
			configID = node.GetID()
		}
	}
	if configID == "" || configID == "cfgShared" {
		t.Fatalf("shared config was not imported with a reminted id: %q", configID)
	}

	if err := noderunner.ExpandComponents(workflow, false); err != nil {
		t.Fatalf("ExpandComponents failed: %v", err)
	}
	var query nodestore.NodeInterface
	for _, node := range workflow.GetNodes() {
		if node.GetType() == "mysql" {
			query = node
		}
		if node.GetType() == "MySQLdatabase" && node.GetID() != configID {
			t.Fatalf("shared config id changed during expansion: %q want %q", node.GetID(), configID)
		}
	}
	if query == nil {
		t.Fatal("expanded workflow missing mysql query node")
	}
	if !strings.Contains(query.GetID(), "/") {
		t.Fatalf("mysql query was not expanded inside the component namespace: %q", query.GetID())
	}
	if got := query.GetData()["mydb"]; got != configID {
		t.Fatalf("expanded mysql mydb = %#v, want shared config id %q", got, configID)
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
