package app_test

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/dracory/nodebase"
	"github.com/dracory/noderun/internal/app"
	"github.com/dracory/noderun/internal/auth"
	"github.com/dracory/noderun/internal/config"
	"github.com/dracory/noderun/internal/routes"
	"github.com/dracory/nodestore"
)

func integrationConfig(t *testing.T) config.ConfigInterface {
	t.Helper()
	dataDir := t.TempDir()
	t.Setenv("NODERUN_DATA_DIR", dataDir)
	t.Setenv("NODERUN_ADMIN_PASSWORD", "")
	t.Setenv("NODERUN_ADMIN_PASSWORD_HASH", "$2a$10$RRomtrADL7RWv6Hb.ZK/FOXqRLy4sH1ju85mvfHUFJcwZ9I.fkRjq")
	t.Setenv("NODERUN_CREDENTIALS_KEY", "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f")
	t.Setenv("APP_ENV", "testing")
	t.Setenv("DB_DRIVER", "sqlite")
	t.Setenv("DB_DATABASE", filepath.Join(dataDir, "noderun.db"))
	cfg, err := config.NewFromEnv()
	if err != nil {
		t.Fatalf("config.NewFromEnv failed: %v", err)
	}
	return cfg
}

func hookWorkflow() nodestore.WorkflowInterface {
	wf := nodestore.NewWorkflow("restart hook")
	wf.AddNode(nodestore.NewNode("trigger", "httpTrigger").SetData(map[string]any{
		"method": "POST", "path": "/setup", "listener": "main",
	}))
	wf.AddNode(nodestore.NewNode("template", "template").SetData(map[string]any{
		"syntax": "plain", "template": "restart-ok", "field": "payload", "fieldType": "msg", "output": "str",
	}))
	wf.AddNode(nodestore.NewNode("response", "httpResponse").SetData(map[string]any{}))
	wf.AddEdge(nodestore.NewEdge("edge-1", "trigger", "template"))
	wf.AddEdge(nodestore.NewEdge("edge-2", "template", "response"))
	return wf
}

func startupURLWorkflow() nodestore.WorkflowInterface {
	wf := nodestore.NewWorkflow("startup url observer")
	wf.AddNode(nodestore.NewNode("observe-url", "function").SetData(map[string]any{
		"func": "return msg;",
		"initialize": `var url = global.get('base_url');
if (!url) { throw new Error('base_url missing'); }
global.set('startup_base_url', url);`,
	}))
	return wf
}

func authenticatedClient(t *testing.T, base *httptest.Server) *http.Client {
	t.Helper()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	client := base.Client()
	client.Jar = jar
	resp, err := client.Get(base.URL + auth.LoginPath)
	if err != nil {
		t.Fatalf("GET /login failed: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	match := regexp.MustCompile(`name="csrf_token" value="([^"]+)"`).FindSubmatch(body)
	if len(match) != 2 {
		t.Fatalf("login form missing csrf token: %s", body)
	}
	resp, err = client.PostForm(base.URL+auth.LoginPath, map[string][]string{
		"csrf_token": {string(match[1])},
		"password":   {"test-password"},
	})
	if err != nil {
		t.Fatalf("POST /login failed: %v", err)
	}
	_ = resp.Body.Close()
	return client
}

func postHook(t *testing.T, client *http.Client, url string) string {
	t.Helper()
	resp, err := client.Post(url+"/setup", "application/json", strings.NewReader(`{"name":"noderun"}`))
	if err != nil {
		t.Fatalf("POST /setup failed: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /setup status = %d, body %s", resp.StatusCode, body)
	}
	return string(body)
}

func TestMainListenerFlowSurvivesApplicationRestart(t *testing.T) {
	cfg := integrationConfig(t)
	first, err := app.New(cfg)
	if err != nil {
		t.Fatalf("first app.New failed: %v", err)
	}

	ctx := context.Background()
	wf := hookWorkflow()
	if err := first.GetNodeStore().WorkflowCreate(ctx, wf); err != nil {
		t.Fatalf("WorkflowCreate failed: %v", err)
	}
	if _, err := first.GetWorkflowEngine().DeployWorkflow(ctx, wf, nodestore.NewMessage()); err != nil {
		t.Fatalf("DeployWorkflow failed: %v", err)
	}
	wf.SetDeployed(true)
	if err := first.GetNodeStore().WorkflowUpdate(ctx, wf); err != nil {
		t.Fatalf("WorkflowUpdate failed: %v", err)
	}

	firstServer := httptest.NewServer(routes.Router(first))
	if got := postHook(t, firstServer.Client(), firstServer.URL); got != "restart-ok" {
		t.Fatalf("first public response = %q", got)
	}
	if got := postHook(t, authenticatedClient(t, firstServer), firstServer.URL); got != "restart-ok" {
		t.Fatalf("first authenticated response = %q", got)
	}
	firstServer.Close()
	if err := first.ShutdownWorkflows(ctx); err != nil {
		t.Fatalf("ShutdownWorkflows failed: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("first Close failed: %v", err)
	}

	second, err := app.New(cfg)
	if err != nil {
		t.Fatalf("second app.New failed: %v", err)
	}
	defer func() { _ = second.Close() }()
	secondServer := httptest.NewServer(routes.Router(second))
	defer secondServer.Close()

	deadline := time.Now().Add(5 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		func() {
			resp, err := secondServer.Client().Post(secondServer.URL+"/setup", "application/json", strings.NewReader(`{"name":"noderun"}`))
			if err != nil {
				lastErr = err
				return
			}
			defer func() { _ = resp.Body.Close() }()
			body, _ := io.ReadAll(resp.Body)
			if resp.StatusCode == http.StatusOK && string(body) == "restart-ok" {
				lastErr = nil
				return
			}
			lastErr = fmt.Errorf("status %d body %q", resp.StatusCode, body)
		}()
		if lastErr == nil {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("restarted app did not resume deployed workflow: %v", lastErr)
}

func TestBaseURLIsAvailableToOnStartAfterRestart(t *testing.T) {
	cfg := integrationConfig(t)
	cfg.SetAppUrl("http://first.example.com")
	first, err := app.New(cfg)
	if err != nil {
		t.Fatalf("first app.New failed: %v", err)
	}

	ctx := context.Background()
	wf := startupURLWorkflow()
	if err := first.GetNodeStore().WorkflowCreate(ctx, wf); err != nil {
		t.Fatalf("WorkflowCreate failed: %v", err)
	}
	if _, err := first.GetWorkflowEngine().DeployWorkflow(ctx, wf, nodestore.NewMessage()); err != nil {
		t.Fatalf("DeployWorkflow failed: %v", err)
	}
	wf.SetDeployed(true)
	if err := first.GetNodeStore().WorkflowUpdate(ctx, wf); err != nil {
		t.Fatalf("WorkflowUpdate failed: %v", err)
	}
	if err := first.ShutdownWorkflows(ctx); err != nil {
		t.Fatalf("ShutdownWorkflows failed: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("first Close failed: %v", err)
	}

	cfg.SetAppUrl("http://second.example.com")
	second, err := app.New(cfg)
	if err != nil {
		t.Fatalf("second app.New failed: %v", err)
	}
	defer func() { _ = second.Close() }()

	store := second.GetWorkflowEngine().ResolvedContextStore()
	deadline := time.Now().Add(5 * time.Second)
	var value interface{}
	var ok bool
	var readErr error
	for time.Now().Before(deadline) {
		value, ok, readErr = store.GetContext(nodebase.ContextScopeGlobal, "", "startup_base_url")
		if readErr == nil && ok && value == cfg.GetAppUrl() {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("On Start did not observe restarted APP_URL: value=%#v ok=%v err=%v", value, ok, readErr)
}
