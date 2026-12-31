package routes

import (
	"net/http"
	"net/url"
	"strings"
)

// CleanDuplicateSlashes redirects paths containing duplicate slashes to their
// cleaned form before route matching.
func CleanDuplicateSlashes(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		cleaned := r.URL.Path
		for strings.Contains(cleaned, "//") {
			cleaned = strings.ReplaceAll(cleaned, "//", "/")
		}
		if cleaned == r.URL.Path {
			next.ServeHTTP(w, r)
			return
		}
		target := (&url.URL{Path: cleaned, RawQuery: r.URL.RawQuery}).String()
		status := http.StatusTemporaryRedirect
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			status = http.StatusMovedPermanently
		}
		http.Redirect(w, r, target, status)
	})
}
