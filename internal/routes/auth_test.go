package routes

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/dracory/noderun/internal/auth"
)

func TestUnauthenticatedAdminAPIAndNodeEndpointsAreRejected(t *testing.T) {
	a := newTestApp(t)
	defer func() { _ = a.Close() }()
	server := httptest.NewServer(Router(a))
	defer server.Close()
	client := server.Client()
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }

	t.Run("admin ui is not served", func(t *testing.T) {
		req, err := http.NewRequest(http.MethodGet, server.URL+"/", nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Accept", "text/html")
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusSeeOther {
			t.Fatalf("GET / status = %d, want redirect", resp.StatusCode)
		}
		if location := resp.Header.Get("Location"); !strings.HasPrefix(location, auth.LoginPath) {
			t.Fatalf("GET / redirected to %q, want auth login path", location)
		}
	})

	t.Run("api returns 401", func(t *testing.T) {
		resp, err := client.Post(server.URL+"/api/workflow-fetch-all", "application/json", strings.NewReader(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("POST /api status = %d, want 401", resp.StatusCode)
		}
	})

	t.Run("get node endpoint returns 401 without a redirect", func(t *testing.T) {
		resp, err := server.Client().Get(server.URL + "/hook")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("GET /hook status = %d, want 401", resp.StatusCode)
		}
	})

	t.Run("node endpoint returns 401", func(t *testing.T) {
		resp, err := client.Post(server.URL+"/hook", "application/json", strings.NewReader(`{}`))
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("POST /hook status = %d, want 401", resp.StatusCode)
		}
	})
}
