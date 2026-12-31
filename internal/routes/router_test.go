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
	t.Setenv("NODERUN_DATA_DIR", t.TempDir())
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

func TestRootEndpointServesAdmin(t *testing.T) {
	a := newTestApp(t)
	defer func() { _ = a.Close() }()
	r := Router(a)

	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()

	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Errorf("expected status 200, got %d", rec.Code)
	}

	body := rec.Body.String()
	if !strings.Contains(body, "Dashboard") {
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

func TestGzipOnlyEncodingDropsDeflateOnlyRequests(t *testing.T) {
	middleware := gzipOnlyEncoding()
	handler := middleware.Execute(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Accept-Encoding"); got != "" {
			t.Fatalf("Accept-Encoding = %q, want removed", got)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Accept-Encoding", "deflate")
	handler.ServeHTTP(httptest.NewRecorder(), req)
}

func TestGzipOnlyEncodingPreservesFractionalQuality(t *testing.T) {
	middleware := gzipOnlyEncoding()
	handler := middleware.Execute(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := r.Header.Get("Accept-Encoding"); got != "gzip" {
			t.Fatalf("Accept-Encoding = %q, want gzip", got)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("Accept-Encoding", "deflate, gzip;q=0.5")
	handler.ServeHTTP(httptest.NewRecorder(), req)
}
