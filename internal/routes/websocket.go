package routes

import (
	"bufio"
	"errors"
	"net"
	"net/http"

	"github.com/dracory/noderun/internal/auth"

	"github.com/dracory/rtr"
)

type trackedConn struct {
	net.Conn
	untrack func()
}

func (c *trackedConn) Close() error {
	err := c.Conn.Close()
	c.untrack()
	return err
}

type sessionHijackWriter struct {
	http.ResponseWriter
	manager   *auth.Manager
	sessionID string
}

func (w *sessionHijackWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hijacker, ok := w.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, errors.New("response writer does not support hijacking")
	}
	conn, rw, err := hijacker.Hijack()
	if err != nil {
		return nil, nil, err
	}
	return &trackedConn{Conn: conn, untrack: w.manager.TrackWebsocket(w.sessionID, conn)}, rw, nil
}

func (w *sessionHijackWriter) Flush() {
	if flusher, ok := w.ResponseWriter.(http.Flusher); ok {
		flusher.Flush()
	}
}

func (w *sessionHijackWriter) Push(target string, opts *http.PushOptions) error {
	if pusher, ok := w.ResponseWriter.(http.Pusher); ok {
		return pusher.Push(target, opts)
	}
	return http.ErrNotSupported
}

func websocketSessionTracking(authManager *auth.Manager) rtr.MiddlewareInterface {
	return rtr.NewMiddleware().SetName("WebsocketSessionTracking").SetHandler(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if authManager == nil || !isWebsocketRequest(r) || !authManager.IsAuthenticated(r) {
				next.ServeHTTP(w, r)
				return
			}
			next.ServeHTTP(&sessionHijackWriter{
				ResponseWriter: w,
				manager:        authManager,
				sessionID:      authManager.SessionID(r),
			}, r)
		})
	})
}
