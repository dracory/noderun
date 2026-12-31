package routes

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dracory/noderun/internal/app"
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

func TestRootEndpoint(t *testing.T) {
	a := newTestApp(t)
	r := Router(a)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", rec.Code)
	}

	body := rec.Body.String()
	if !strings.Contains(body, "noderun") {
		t.Errorf("expected body to contain 'noderun', got %q", body)
	}
	if !strings.Contains(body, "running") {
		t.Errorf("expected body to contain 'running', got %q", body)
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

func TestRootEndpointAcceptsHead(t *testing.T) {
	a := newTestApp(t)
	r := Router(a)
	req := httptest.NewRequest(http.MethodHead, "/", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("HEAD / status = %d, want 200", rec.Code)
	}
	if rec.Body.Len() != 0 {
		t.Fatalf("HEAD / body length = %d, want 0", rec.Body.Len())
	}
}
