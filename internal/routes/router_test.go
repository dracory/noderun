package routes

import (
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/dracory/noderun/internal/app"
	"github.com/dracory/noderun/internal/auth"
	"github.com/dracory/noderun/internal/config"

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
