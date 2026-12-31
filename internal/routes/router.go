// Package routes assembles the HTTP router.
package routes

import (
	"net/http"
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

func globalMiddlewares(app app.AppInterface) []rtr.MiddlewareInterface {
	middlewares := []rtr.MiddlewareInterface{
		skipWebsocket("Compress", rtrMiddleware.CompressMiddleware(5, "text/html", "text/css", "text/javascript", "application/javascript", "application/json")),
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

func routes(app app.AppInterface) []rtr.RouteInterface {
	admin := app.GetNodeAdmin()
	authManager := app.GetAuthManager()
	return []rtr.RouteInterface{
		rtr.Get(auth.LoginPath, authManager.LoginHandler),
		rtr.Post(auth.LoginPath, authManager.LoginHandler),
		rtr.Get(auth.SetupPath, authManager.SetupHandler),
		rtr.Post(auth.SetupPath, authManager.SetupHandler),
		rtr.NewRoute().SetPath(auth.LogoutPath).SetHandler(authManager.LogoutHandler),
		rtr.NewRoute().SetPath("/*").SetHandler(admin.ServeHTTP),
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
