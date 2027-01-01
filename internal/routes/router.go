// Package routes assembles the HTTP router.
package routes

import (
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/dracory/noderun/internal/app"
	"github.com/dracory/noderun/internal/auth"

	"github.com/dracory/rtr"
	rtrMiddleware "github.com/dracory/rtr/middlewares"
)

func isWebsocketRequest(r *http.Request) bool {
	return strings.EqualFold(r.Header.Get("Upgrade"), "websocket")
}

func skipWebsocket(name string, middleware rtr.MiddlewareInterface) rtr.MiddlewareInterface {
	return rtr.NewMiddleware().SetName(name).SetHandler(func(next http.Handler) http.Handler {
		wrapped := middleware.Execute(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if isWebsocketRequest(r) {
				next.ServeHTTP(w, r)
				return
			}
			wrapped.ServeHTTP(w, r)
		})
	})
}

func normalizedGzipEncoding(header string) string {
	if header == "" {
		return ""
	}
	gzipSeen := false
	gzipAccepted := false
	wildcardAccepted := false
	for _, part := range strings.Split(header, ",") {
		segments := strings.Split(strings.ToLower(part), ";")
		token := strings.TrimSpace(segments[0])
		accepted := true
		for _, param := range segments[1:] {
			name, value, ok := strings.Cut(strings.TrimSpace(param), "=")
			if !ok || name != "q" {
				continue
			}
			q, err := strconv.ParseFloat(value, 64)
			accepted = err == nil && q > 0
		}
		switch token {
		case "gzip":
			gzipSeen = true
			gzipAccepted = accepted
		case "*":
			wildcardAccepted = accepted
		}
	}
	if gzipAccepted || (!gzipSeen && wildcardAccepted) {
		return "gzip"
	}
	return ""
}

func gzipCompression() rtr.MiddlewareInterface {
	compressor := rtrMiddleware.CompressMiddleware(5, "text/html", "text/css", "text/javascript", "application/javascript", "application/json")
	return rtr.NewMiddleware().SetName("GzipCompression").SetHandler(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if isWebsocketRequest(r) {
				next.ServeHTTP(w, r)
				return
			}
			negotiation := r.Clone(r.Context())
			negotiation.Header = r.Header.Clone()
			if encoding := normalizedGzipEncoding(negotiation.Header.Get("Accept-Encoding")); encoding != "" {
				negotiation.Header.Set("Accept-Encoding", encoding)
			} else {
				negotiation.Header.Del("Accept-Encoding")
			}
			preserveRequest := http.HandlerFunc(func(cw http.ResponseWriter, _ *http.Request) {
				next.ServeHTTP(cw, r)
			})
			compressor.Execute(preserveRequest).ServeHTTP(w, negotiation)
		})
	})
}

func globalMiddlewares(app app.AppInterface) []rtr.MiddlewareInterface {
	middlewares := []rtr.MiddlewareInterface{
		gzipCompression(),
		websocketSessionTracking(app.GetAuthManager()),
	}

	if app.GetConfig() != nil && !app.GetConfig().IsEnvTesting() {
		middlewares = append(middlewares,
			skipWebsocket("Logger", rtrMiddleware.LoggerMiddleware()),
			skipWebsocket("Recovery", rtrMiddleware.RecoveryMiddleware()),
		)
	}

	return middlewares
}

func escapedRequestSegments(r *http.Request) []string {
	rawSegments := strings.Split(strings.TrimPrefix(r.URL.EscapedPath(), "/"), "/")
	segments := make([]string, len(rawSegments))
	for i, raw := range rawSegments {
		decoded, err := url.PathUnescape(raw)
		if err != nil {
			decoded = raw
		}
		segments[i] = decoded
	}
	return segments
}

func fixedEscapedPathMatches(r *http.Request, path string) bool {
	want := strings.Split(strings.TrimPrefix(path, "/"), "/")
	got := escapedRequestSegments(r)
	if len(got) != len(want) {
		return false
	}
	for i := range want {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

func routes(app app.AppInterface) []rtr.RouteInterface {
	admin := app.GetNodeAdmin()
	authManager := app.GetAuthManager()
	publicEndpoints := admin.PublicEndpoints()
	rootHandler := func(w http.ResponseWriter, r *http.Request) {
		if fixedEscapedPathMatches(r, auth.LoginPath) && (r.Method == http.MethodGet || r.Method == http.MethodPost) {
			authManager.LoginHandler(w, r)
			return
		}
		if fixedEscapedPathMatches(r, auth.LogoutPath) {
			authManager.LogoutHandler(w, r)
			return
		}
		if publicEndpoints.Matches(r) {
			publicEndpoints.ServeHTTP(w, r)
			return
		}
		admin.ServeHTTP(w, r)
	}
	return []rtr.RouteInterface{
		rtr.NewRoute().SetPath("/*").SetHandler(rootHandler),
	}
}

// Router returns the root HTTP router. NodeRun deliberately does not use
// pico's 30-second timeout middleware: listener:"main" node endpoints and
// websocket connections are mounted dynamically under this same catch-all,
// so a fixed deadline would cancel legitimate long-running node traffic.
func Router(app app.AppInterface) rtr.RouterInterface {
	r := rtr.NewRouter()

	r.AddBeforeMiddlewares(globalMiddlewares(app))

	for _, route := range routes(app) {
		r.AddRoute(route)
	}

	return r
}
