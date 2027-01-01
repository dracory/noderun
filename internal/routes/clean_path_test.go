package routes

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestCleanDuplicateSlashesRedirectsBeforeRouting(t *testing.T) {
	handler := CleanDuplicateSlashes(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest(http.MethodGet, "//?a=1", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusMovedPermanently {
		t.Fatalf("status = %d, want 301", rec.Code)
	}
	if got := rec.Header().Get("Location"); got != "/?a=1" {
		t.Fatalf("Location = %q, want cleaned root", got)
	}
}

func TestCleanDuplicateSlashesPreservesEncodedSlashes(t *testing.T) {
	handler := CleanDuplicateSlashes(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest(http.MethodGet, "/lookup/https%3A%2F%2Fexample.com", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusNoContent {
		t.Fatalf("status = %d, want 204; encoded slashes must not be redirected as separators", rec.Code)
	}
}

func TestCleanDuplicateSlashesEscapesBackslashesInRedirect(t *testing.T) {
	handler := CleanDuplicateSlashes(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	req := httptest.NewRequest(http.MethodGet, "//%5C/evil.example", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	location := rec.Header().Get("Location")
	if strings.Contains(location, `\`) {
		t.Fatalf("Location contains a raw backslash: %q", location)
	}
	if !strings.HasPrefix(location, "/") || strings.HasPrefix(location, "//") {
		t.Fatalf("Location is not a safe local path: %q", location)
	}
}
