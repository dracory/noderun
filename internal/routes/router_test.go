package routes

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/dracory/noderun/internal/app"
	"github.com/dracory/noderun/internal/auth"
	"github.com/dracory/noderun/internal/config"

	"github.com/dracory/nodestore"
	"github.com/dracory/rtr"
	_ "modernc.org/sqlite"
)

func newTestApp(t *testing.T) app.AppInterface {
	t.Helper()
	t.Setenv("APP_HOST", "127.0.0.1")
	t.Setenv("APP_PORT", "8080")
	t.Setenv("APP_ENV", "testing")
	t.Setenv("APP_NAME", "NodeRunTest")
	t.Setenv("APP_URL", "http://localhost:8080")
	t.Setenv("NODERUN_DATA_DIR", t.TempDir())
	t.Setenv("NODERUN_ADMIN_PASSWORD", "")
	t.Setenv("NODERUN_ADMIN_PASSWORD_HASH", "$2a$10$RRomtrADL7RWv6Hb.ZK/FOXqRLy4sH1ju85mvfHUFJcwZ9I.fkRjq")
	t.Setenv("NODERUN_CREDENTIALS_KEY", "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f")
	t.Setenv("DB_DRIVER", "sqlite")
	t.Setenv("DB_DATABASE", ":memory:")

	cfg, err := config.NewFromEnv()
	if err != nil {
		panic("failed to create test config: " + err.Error())
	}

	a, err := app.New(cfg)
	if err != nil {
		panic("failed to create test app: " + err.Error())
	}
	return a
}

func TestRouterNotNil(t *testing.T) {
	a := newTestApp(t)
	r := Router(a)
	if r == nil {
		t.Fatal("Router() returned nil")
	}
}

func TestRouterHasRoutes(t *testing.T) {
	a := newTestApp(t)
	r := Router(a)
	if len(r.GetRoutes()) == 0 {
		t.Fatal("Router() has no routes")
	}
}

func authenticatedServer(t *testing.T, handler http.Handler) (*httptest.Server, *http.Client) {
	t.Helper()
	server := httptest.NewServer(handler)
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	client := server.Client()
	client.Jar = jar

	resp, err := client.Get(server.URL + auth.LoginPath)
	if err != nil {
		t.Fatalf("GET /login failed: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("read login form: %v", err)
	}
	match := regexp.MustCompile(`name="csrf_token" value="([^"]+)"`).FindSubmatch(body)
	if len(match) != 2 {
		t.Fatalf("login form missing csrf token: %s", body)
	}
	resp, err = client.PostForm(server.URL+auth.LoginPath, map[string][]string{
		"csrf_token": {string(match[1])},
		"password":   {"test-password"},
		"next":       {"/"},
	})
	if err != nil {
		t.Fatalf("POST /login failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("login did not reach admin, status %d", resp.StatusCode)
	}
	return server, client
}

func deployWorkflow(t *testing.T, a app.AppInterface, workflow nodestore.WorkflowInterface) {
	t.Helper()
	if _, err := a.GetWorkflowEngine().DeployWorkflow(context.Background(), workflow, nil); err != nil {
		t.Fatalf("deploy workflow %s: %v", workflow.GetID(), err)
	}
	t.Cleanup(func() { _ = a.GetWorkflowEngine().StopWorkflow(workflow.GetID()) })
}

func deployHTTPTriggerFlow(t *testing.T, a app.AppInterface, workflowID, path string) {
	t.Helper()
	workflow := nodestore.NewWorkflow(workflowID).SetID(workflowID).SetNodes([]nodestore.NodeInterface{
		nodestore.NewNode("trigger", "httpTrigger").SetData(map[string]interface{}{
			"method":   "GET",
			"path":     path,
			"listener": "main",
		}),
		nodestore.NewNode("echo", "function").SetData(map[string]interface{}{
			"func": "msg.payload = msg.req; return msg;",
		}),
		nodestore.NewNode("response", "httpResponse").SetData(map[string]interface{}{}),
	}).SetEdges([]nodestore.EdgeInterface{
		nodestore.NewEdge("e1", "trigger", "echo"),
		nodestore.NewEdge("e2", "echo", "response"),
	})
	deployWorkflow(t, a, workflow)
}

func TestPublicFlowEndpointServesWithoutSession(t *testing.T) {
	a := newTestApp(t)
	defer func() { _ = a.Close() }()
	deployHTTPTriggerFlow(t, a, "wf-public-endpoint", "/hello")

	server := httptest.NewServer(Router(a))
	defer server.Close()
	anonymousClient := &http.Client{}

	resp, err := anonymousClient.Get(server.URL + "/hello")
	if err != nil {
		t.Fatalf("GET /hello failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("public flow endpoint status = %d, want 200", resp.StatusCode)
	}

	resp, err = anonymousClient.Get(server.URL + "/missing")
	if err != nil {
		t.Fatalf("GET /missing failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unmatched path must fall through to authenticated admin, got %d", resp.StatusCode)
	}

	if err := a.GetWorkflowEngine().StopWorkflow("wf-public-endpoint"); err != nil {
		t.Fatalf("stop workflow: %v", err)
	}
	resp, err = anonymousClient.Get(server.URL + "/hello")
	if err != nil {
		t.Fatalf("GET stopped /hello failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("stopped endpoint must unregister and fall through, got %d", resp.StatusCode)
	}
}

func TestPublicFlowEndpointEncodedURLWildcard(t *testing.T) {
	a := newTestApp(t)
	defer func() { _ = a.Close() }()
	deployHTTPTriggerFlow(t, a, "wf-encoded-url-endpoint", "/lookup/:url")

	server := httptest.NewServer(CleanDuplicateSlashes(Router(a)))
	defer server.Close()

	resp, err := server.Client().Get(server.URL + "/lookup/https%3A%2F%2Fexample.com")
	if err != nil {
		t.Fatalf("GET encoded URL endpoint failed: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("encoded URL endpoint status = %d, want 200", resp.StatusCode)
	}
	var body struct {
		Params map[string]string `json:"params"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode endpoint response: %v", err)
	}
	if got := body.Params["url"]; got != "https://example.com" {
		t.Fatalf("url param = %q, want https://example.com", got)
	}
}

func TestPublicFlowEndpointEncodedLoginPathStaysInWildcard(t *testing.T) {
	a := newTestApp(t)
	defer func() { _ = a.Close() }()
	deployHTTPTriggerFlow(t, a, "wf-encoded-login-endpoint", "/:resource")

	server := httptest.NewServer(Router(a))
	defer server.Close()

	resp, err := server.Client().Get(server.URL + "/api%2Fauth%2Flogin")
	if err != nil {
		t.Fatalf("GET encoded login endpoint failed: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("encoded login endpoint status = %d, want flow 200", resp.StatusCode)
	}
	var body struct {
		Params map[string]string `json:"params"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatalf("decode endpoint response: %v", err)
	}
	if got := body.Params["resource"]; got != "api/auth/login" {
		t.Fatalf("resource param = %q, want api/auth/login", got)
	}
}

func deploySubmitAuthFlow(t *testing.T, a app.AppInterface, workflowID, path string) {
	t.Helper()
	workflow := nodestore.NewWorkflow(workflowID).SetID(workflowID).SetNodes([]nodestore.NodeInterface{
		nodestore.NewNode("submit", "submitIn").SetData(map[string]interface{}{
			"path":     path,
			"listener": "main",
			"auth":     "admin",
		}),
		nodestore.NewNode("queue", "queue").SetData(map[string]interface{}{
			"hold": true, "backend": "dir", "dir": t.TempDir(),
		}),
	}).SetEdges([]nodestore.EdgeInterface{
		nodestore.NewEdge("e1", "submit", "queue"),
	})
	deployWorkflow(t, a, workflow)
}

func awaitSubmittedBy(t *testing.T, a app.AppInterface, workflowID string) any {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if queue, ok := a.GetWorkflowEngine().QueueHandle(workflowID, "queue"); ok {
			if items := queue.Items(); len(items) > 0 {
				submit, _ := items[len(items)-1].Payload.GetMetadata()["submit"].(map[string]interface{})
				return submit["submittedBy"]
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatal("no submitted message reached the queue")
	return nil
}

func TestSubmitEndpointKeepsPerNodeAdminAuth(t *testing.T) {
	a := newTestApp(t)
	defer func() { _ = a.Close() }()
	deploySubmitAuthFlow(t, a, "wf-submit-auth", "/upload")

	server, authenticatedClient := authenticatedServer(t, Router(a))
	defer server.Close()
	anonymousClient := &http.Client{}

	resp, err := anonymousClient.Get(server.URL + "/upload")
	if err != nil {
		t.Fatalf("GET /upload failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("wrong method on public submit path = %d, want 405", resp.StatusCode)
	}

	resp, err = anonymousClient.Post(server.URL+"/upload?filename=hello.txt", "text/plain", strings.NewReader("hello"))
	if err != nil {
		t.Fatalf("anonymous POST /upload failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("anonymous submit status = %d, want 401", resp.StatusCode)
	}

	resp, err = authenticatedClient.Post(server.URL+"/upload?filename=hello.txt", "text/plain", strings.NewReader("hello"))
	if err != nil {
		t.Fatalf("authenticated POST /upload failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("authenticated submit status = %d, want 200", resp.StatusCode)
	}

	if got := awaitSubmittedBy(t, a, "wf-submit-auth"); got != "admin" {
		t.Fatalf("submittedBy = %v, want admin", got)
	}
}

func TestSubmitEndpointAcceptsBasicAdminCredentials(t *testing.T) {
	a := newTestApp(t)
	defer func() { _ = a.Close() }()
	deploySubmitAuthFlow(t, a, "wf-submit-basic-auth", "/upload-basic")

	server := httptest.NewServer(Router(a))
	defer server.Close()

	req, err := http.NewRequest(http.MethodPost, server.URL+"/upload-basic?filename=hello.txt", strings.NewReader("hello"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "text/plain")
	req.SetBasicAuth("admin", "wrong-password")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatalf("wrong-password POST failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("wrong-password submit status = %d, want 401", resp.StatusCode)
	}
	if got := resp.Header.Get("WWW-Authenticate"); got == "" {
		t.Fatal("direct loopback should receive a Basic challenge")
	}

	req, err = http.NewRequest(http.MethodPost, server.URL+"/upload-basic?filename=hello.txt", strings.NewReader("hello"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "text/plain")
	req.SetBasicAuth("admin", "test-password")
	resp, err = server.Client().Do(req)
	if err != nil {
		t.Fatalf("basic-auth POST failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("basic-auth submit status = %d, want 200", resp.StatusCode)
	}
	if got := awaitSubmittedBy(t, a, "wf-submit-basic-auth"); got != "admin" {
		t.Fatalf("submittedBy = %v, want admin", got)
	}
}

func TestSubmitEndpointSuppressesBasicChallengeOnProxiedPlaintext(t *testing.T) {
	a := newTestApp(t)
	defer func() { _ = a.Close() }()
	deploySubmitAuthFlow(t, a, "wf-submit-no-challenge", "/upload-no-challenge")

	server := httptest.NewServer(Router(a))
	defer server.Close()

	req, err := http.NewRequest(http.MethodPost, server.URL+"/upload-no-challenge?filename=hello.txt", strings.NewReader("hello"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "text/plain")
	req.Header.Set("X-Forwarded-Proto", "http")
	resp, err := server.Client().Do(req)
	if err != nil {
		t.Fatalf("proxied plaintext POST failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("proxied plaintext submit status = %d, want 403", resp.StatusCode)
	}
	if got := resp.Header.Get("WWW-Authenticate"); got != "" {
		t.Fatalf("proxied plaintext must not receive a Basic challenge, got %q", got)
	}
}

func TestReservedAdminPathFallsThroughPastWildcardFlow(t *testing.T) {
	a := newTestApp(t)
	defer func() { _ = a.Close() }()
	deployHTTPTriggerFlow(t, a, "wf-wildcard-manifest", "/:tenant/manifest")

	server := httptest.NewServer(Router(a))
	defer server.Close()

	resp, err := server.Client().Get(server.URL + "/tenant/manifest")
	if err != nil {
		t.Fatalf("GET /tenant/manifest failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("wildcard flow status = %d, want 200", resp.StatusCode)
	}

	req, err := http.NewRequest(http.MethodGet, server.URL+"/dashboard/manifest", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Accept", "application/json")
	resp, err = server.Client().Do(req)
	if err != nil {
		t.Fatalf("GET /dashboard/manifest failed: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("reserved dashboard path status = %d, want 401", resp.StatusCode)
	}
}

func TestRootEndpointServesAdmin(t *testing.T) {
	a := newTestApp(t)
	defer func() { _ = a.Close() }()
	server, client := authenticatedServer(t, Router(a))
	defer server.Close()

	resp, err := client.Get(server.URL + "/")
	if err != nil {
		t.Fatalf("GET / failed: %v", err)
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}

	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected status 200, got %d", resp.StatusCode)
	}
	if !strings.Contains(string(body), "Dashboard") {
		t.Errorf("expected body to contain admin dashboard, got %q", body)
	}
}

func TestGlobalMiddlewaresTesting(t *testing.T) {
	mw := globalMiddlewares(newTestApp(t))
	if len(mw) == 0 {
		t.Fatal("expected at least some middlewares")
	}

	for _, m := range mw {
		if m == nil {
			t.Fatal("found nil middleware")
		}
	}
}

func TestRoutesList(t *testing.T) {
	a := newTestApp(t)
	rs := routes(a)
	if len(rs) == 0 {
		t.Fatal("routes() returned empty list")
	}

	for _, r := range rs {
		if r == nil {
			t.Fatal("found nil route")
		}
	}
}

func TestRouterImplementsInterface(t *testing.T) {
	a := newTestApp(t)
	r := Router(a)

	var _ = rtr.RouterInterface(r)
}

func TestHeadMethodReachesCatchallUnchanged(t *testing.T) {
	a := newTestApp(t)
	defer func() { _ = a.Close() }()
	r := rtr.NewRouter()
	r.AddBeforeMiddlewares(globalMiddlewares(a))
	r.AddRoute(rtr.NewRoute().SetPath("/*").SetHandler(func(w http.ResponseWriter, req *http.Request) {
		w.Header().Set("X-Test-Method", req.Method)
		w.WriteHeader(http.StatusNoContent)
	}))

	req := httptest.NewRequest(http.MethodHead, "/node-endpoint", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if got := rec.Header().Get("X-Test-Method"); got != http.MethodHead {
		t.Fatalf("handler method = %q, want HEAD", got)
	}
}

func TestNormalizedGzipEncodingDropsDeflateOnlyRequests(t *testing.T) {
	if got := normalizedGzipEncoding("deflate"); got != "" {
		t.Fatalf("normalized encoding = %q, want empty", got)
	}
}

func TestNormalizedGzipEncodingPreservesFractionalQuality(t *testing.T) {
	if got := normalizedGzipEncoding("deflate, gzip;q=0.5"); got != "gzip" {
		t.Fatalf("normalized encoding = %q, want gzip", got)
	}
}

func TestGzipCompressionDoesNotRewriteWorkflowRequestHeaders(t *testing.T) {
	middleware := gzipCompression()
	handler := middleware.Execute(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Accept-Encoding"); got != "br, gzip" {
			t.Fatalf("workflow Accept-Encoding = %q, want original client header", got)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Accept-Encoding", "br, gzip")
	handler.ServeHTTP(httptest.NewRecorder(), req)
}
