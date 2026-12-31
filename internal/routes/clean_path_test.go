package routes

import (
	"net/http"
	"net/http/httptest"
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
