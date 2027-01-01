package routes

import (
	"net/http"
	"strings"
)

// CleanDuplicateSlashes redirects paths containing duplicate literal slash
// separators to their cleaned form before route matching. Escaped slashes
// inside a segment (%2F) are data, not separators, and must be preserved.
func CleanDuplicateSlashes(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		escaped := r.URL.EscapedPath()
		cleaned := escaped
		for strings.Contains(cleaned, "//") {
			cleaned = strings.ReplaceAll(cleaned, "//", "/")
		}
		if cleaned == escaped {
			next.ServeHTTP(w, r)
			return
		}
		target := cleaned
		if r.URL.RawQuery != "" {
			target += "?" + r.URL.RawQuery
		}
		status := http.StatusTemporaryRedirect
		if r.Method == http.MethodGet || r.Method == http.MethodHead {
			status = http.StatusMovedPermanently
		}
		http.Redirect(w, r, target, status)
	})
}
