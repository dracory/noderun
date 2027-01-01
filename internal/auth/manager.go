// Package auth implements NodeRun's single-admin login and session management.
package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"html"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/bcrypt"
)

const (
	sessionCookie     = "noderun_session"
	sessionLifetime   = 12 * time.Hour
	maxLoginFailures  = 5
	loginWindow       = time.Minute
	loginLockout      = time.Minute
	minPasswordLen    = 8
	maxSessions       = 1024
	maxAttemptClients = 1024
)

const (
	// LoginPath is the namespaced browser login route. Auth routes live under
	// nodeadmin's reserved API prefix so workflow endpoints at /login or /logout
	// remain deployable.
	LoginPath  = "/api/auth/login"
	LogoutPath = "/api/auth/logout"
)

// Options configures a Manager.
type Options struct {
	PasswordHash            string
	SecureCookies           bool
	SecureCookiesConfigured bool
	TrustProxy              bool
	AllowInsecureHTTP       bool
	CookieName              string
}

type session struct {
	authenticated bool
	csrf          string
	expiresAt     time.Time
	timer         *time.Timer
}

type loginAttempts struct {
	failures    []time.Time
	lockedUntil time.Time
}

// Manager owns the single admin credential, in-memory sessions, CSRF tokens,
// and login rate limiting.
type Manager struct {
	mu           sync.RWMutex
	passwordHash string
	sessions     map[string]*session
	attempts     map[string]*loginAttempts

	loginMu sync.Mutex

	secureCookies           bool
	secureCookiesConfigured bool
	trustProxy              bool
	allowInsecureHTTP       bool
	cookieName              string
	formCookieName          string

	wsMu     sync.Mutex
	websocks map[string]map[net.Conn]struct{}
}

// NewManager loads the provisioned admin credential. NodeRun does not create
// or store admin passwords locally; operators provision a bcrypt hash, commonly
// generated with `noderun hash-password`.
func NewManager(opts Options) (*Manager, error) {
	if opts.PasswordHash == "" {
		return nil, errors.New("auth: NODERUN_ADMIN_PASSWORD_HASH is required; run `noderun hash-password` and configure its output")
	}
	if !validBcryptHash(opts.PasswordHash) {
		return nil, errors.New("auth: NODERUN_ADMIN_PASSWORD_HASH is not a valid bcrypt hash")
	}
	cookieName := opts.CookieName
	if cookieName == "" {
		cookieName = sessionCookie
	}
	return &Manager{
		passwordHash:            opts.PasswordHash,
		sessions:                map[string]*session{},
		attempts:                map[string]*loginAttempts{},
		secureCookies:           opts.SecureCookies,
		secureCookiesConfigured: opts.SecureCookiesConfigured,
		trustProxy:              opts.TrustProxy,
		allowInsecureHTTP:       opts.AllowInsecureHTTP,
		cookieName:              cookieName,
		formCookieName:          cookieName + "_form",
		websocks:                map[string]map[net.Conn]struct{}{},
	}, nil
}

func validBcryptHash(hash string) bool {
	if len(hash) != 60 || hash[0] != '$' || hash[1] != '2' || hash[3] != '$' || hash[6] != '$' {
		return false
	}
	if hash[2] < 'a' || hash[2] > 'z' {
		return false
	}
	for _, c := range hash[4:6] {
		if c < '0' || c > '9' {
			return false
		}
	}
	for _, c := range hash[7:] {
		if c != '.' && c != '/' && (c < 'A' || c > 'Z') && (c < 'a' || c > 'z') && (c < '0' || c > '9') {
			return false
		}
	}
	_, err := bcrypt.Cost([]byte(hash))
	return err == nil
}

// SessionCookieName derives a per-instance cookie name from the configured
// external URL so browsers do not replace sessions between same-host instances
// listening on different ports.
func SessionCookieName(appURL string) string {
	value := strings.ToLower(strings.TrimSpace(appURL))
	if parsed, err := url.Parse(value); err == nil && parsed.Host != "" {
		port := parsed.Port()
		if port == "" {
			switch parsed.Scheme {
			case "https":
				port = "443"
			default:
				port = "80"
			}
		}
		value = parsed.Scheme + "://" + net.JoinHostPort(parsed.Hostname(), port)
	}
	if value == "" {
		return sessionCookie
	}
	sum := sha256.Sum256([]byte(value))
	return sessionCookie + "_" + hex.EncodeToString(sum[:8])
}

// HashPassword validates and hashes a provisioned admin password.
func HashPassword(password string) ([]byte, error) {
	if strings.ContainsAny(password, "\r\n") {
		return nil, errors.New("password must not contain carriage returns or newlines")
	}
	if len(password) < minPasswordLen {
		return nil, fmt.Errorf("password must be at least %d characters", minPasswordLen)
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return nil, fmt.Errorf("hash password: %w", err)
	}
	return hash, nil
}

func randomToken() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func (m *Manager) cookieSessionID(r *http.Request) string {
	return m.sessionIDFromCookie(r, m.cookieName)
}

func (m *Manager) formSessionID(r *http.Request) string {
	return m.sessionIDFromCookie(r, m.formCookieName)
}

func (m *Manager) sessionIDFromCookie(r *http.Request, name string) string {
	cookie, err := r.Cookie(name)
	if err != nil {
		return ""
	}
	return cookie.Value
}

func (m *Manager) getSession(id string) (*session, bool) {
	m.mu.RLock()
	s, ok := m.sessions[id]
	m.mu.RUnlock()
	if !ok || time.Now().After(s.expiresAt) {
		return nil, false
	}
	copy := *s
	return &copy, true
}

func stopSessionTimer(s *session) {
	if s != nil && s.timer != nil {
		s.timer.Stop()
	}
}

func (m *Manager) pruneSessionsLocked(now time.Time) []string {
	removed := []string{}
	for id, s := range m.sessions {
		if now.After(s.expiresAt) {
			stopSessionTimer(s)
			delete(m.sessions, id)
			removed = append(removed, id)
		}
	}
	for len(m.sessions) >= maxSessions {
		victim := ""
		for id, s := range m.sessions {
			if victim == "" || !s.authenticated {
				victim = id
			}
			if !s.authenticated {
				break
			}
		}
		if victim == "" {
			return removed
		}
		stopSessionTimer(m.sessions[victim])
		delete(m.sessions, victim)
		removed = append(removed, victim)
	}
	return removed
}

// SessionID returns the session identifier carried by the request, if any.
func (m *Manager) SessionID(r *http.Request) string {
	return m.cookieSessionID(r)
}

func (m *Manager) secureCookie(r *http.Request) bool {
	if m.secureCookiesConfigured {
		return m.secureCookies
	}
	if r.TLS != nil || m.secureCookies {
		return true
	}
	return m.trustProxy && strings.EqualFold(strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")), "https")
}

// TrackWebsocket associates an upgraded connection with a session and returns
// an idempotent untrack function.
func (m *Manager) TrackWebsocket(sessionID string, conn net.Conn) func() {
	if sessionID == "" || conn == nil {
		return func() {}
	}
	validSession := func() bool {
		s, ok := m.getSession(sessionID)
		return ok && s.authenticated
	}
	if !validSession() {
		_ = conn.Close()
		return func() {}
	}
	m.wsMu.Lock()
	set := m.websocks[sessionID]
	if set == nil {
		set = map[net.Conn]struct{}{}
		m.websocks[sessionID] = set
	}
	set[conn] = struct{}{}
	m.wsMu.Unlock()
	if !validSession() {
		m.wsMu.Lock()
		if set := m.websocks[sessionID]; set != nil {
			delete(set, conn)
			if len(set) == 0 {
				delete(m.websocks, sessionID)
			}
		}
		m.wsMu.Unlock()
		_ = conn.Close()
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			m.wsMu.Lock()
			if set := m.websocks[sessionID]; set != nil {
				delete(set, conn)
				if len(set) == 0 {
					delete(m.websocks, sessionID)
				}
			}
			m.wsMu.Unlock()
		})
	}
}

func (m *Manager) closeSessionWebsockets(sessionID string) {
	m.wsMu.Lock()
	conns := make([]net.Conn, 0, len(m.websocks[sessionID]))
	for conn := range m.websocks[sessionID] {
		conns = append(conns, conn)
	}
	delete(m.websocks, sessionID)
	m.wsMu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

func (m *Manager) createSession(w http.ResponseWriter, r *http.Request, cookieName string) (string, *session, error) {
	id, err := randomToken()
	if err != nil {
		return "", nil, err
	}
	csrf, err := randomToken()
	if err != nil {
		return "", nil, err
	}
	s := &session{csrf: csrf, expiresAt: time.Now().Add(sessionLifetime)}
	m.mu.Lock()
	removed := m.pruneSessionsLocked(time.Now())
	m.sessions[id] = s
	m.mu.Unlock()
	for _, removedID := range removed {
		m.closeSessionWebsockets(removedID)
	}
	s.timer = time.AfterFunc(time.Until(s.expiresAt), func() {
		m.closeSessionWebsockets(id)
	})
	http.SetCookie(w, &http.Cookie{
		Name:     cookieName,
		Value:    id,
		Path:     "/",
		HttpOnly: true,
		Secure:   m.secureCookie(r),
		SameSite: http.SameSiteStrictMode,
		Expires:  s.expiresAt,
	})
	return id, s, nil
}

func (m *Manager) ensureSession(w http.ResponseWriter, r *http.Request, cookieName string, sessionID func(*http.Request) string) (string, *session, error) {
	if id := sessionID(r); id != "" {
		if s, ok := m.getSession(id); ok {
			return id, s, nil
		}
	}
	return m.createSession(w, r, cookieName)
}

func (m *Manager) ensureFormSession(w http.ResponseWriter, r *http.Request) (string, *session, error) {
	return m.ensureSession(w, r, m.formCookieName, m.formSessionID)
}

func (m *Manager) replaceSession(w http.ResponseWriter, r *http.Request, oldID string, authenticated bool) (string, *session, error) {
	m.mu.Lock()
	if old, ok := m.sessions[oldID]; ok {
		stopSessionTimer(old)
		delete(m.sessions, oldID)
	}
	m.mu.Unlock()
	if oldID != "" {
		m.closeSessionWebsockets(oldID)
	}
	id, s, err := m.createSession(w, r, m.cookieName)
	if err != nil {
		return "", nil, err
	}
	m.mu.Lock()
	s.authenticated = authenticated
	m.mu.Unlock()
	http.SetCookie(w, &http.Cookie{Name: m.formCookieName, Value: "", Path: "/", MaxAge: -1})
	return id, s, nil
}

// IsAuthenticated reports whether the request carries a live authenticated session.
func (m *Manager) IsAuthenticated(r *http.Request) bool {
	id := m.cookieSessionID(r)
	if id == "" {
		return false
	}
	s, ok := m.getSession(id)
	return ok && s.authenticated
}

// AuthUserID returns the stable identity nodeadmin uses for audit display.
func (m *Manager) AuthUserID(r *http.Request) string {
	if m.IsAuthenticated(r) {
		return "admin"
	}
	return ""
}

// secureNodeCredentialTransport reports whether plaintext-sensitive node
// credentials are protected by TLS, a trusted HTTPS proxy hop, or a direct
// loopback client. A trusted proxy's frontend protocol takes precedence over
// backend TLS because credential exposure happens on the client-to-proxy hop.
// Forwarding headers otherwise fail closed: a same-host proxy is
// indistinguishable from a loopback client at the socket layer, so requests
// that identify themselves as proxied are not treated as direct loopback.
func (m *Manager) secureNodeCredentialTransport(r *http.Request) bool {
	if m.allowInsecureHTTP {
		return true
	}
	if m.trustProxy {
		if proto := strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")); proto != "" {
			return strings.EqualFold(proto, "https")
		}
	}
	for _, header := range []string{"Forwarded", "X-Forwarded-For", "X-Forwarded-Proto", "X-Real-Ip", "Via"} {
		if r.Header.Get(header) != "" {
			return false
		}
	}
	if r.TLS != nil {
		return true
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		host = r.RemoteAddr
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// HTTPAuthChallengeAllowed reports whether a failed node endpoint
// authentication may advertise HTTP Basic. It intentionally shares the
// transport policy with Basic credential acceptance so plaintext remote or
// proxied-plaintext requests are rejected without prompting users to send
// reusable admin credentials over an unsafe connection.
func (m *Manager) HTTPAuthChallengeAllowed(r *http.Request) bool {
	return m.secureNodeCredentialTransport(r)
}

// AuthenticateNodeRequest authenticates node-served endpoints that opt into
// admin credentials. An authenticated admin session is accepted first;
// otherwise HTTP Basic must use username "admin" and the provisioned admin
// password over TLS, loopback, or a trusted HTTPS proxy hop. Basic attempts
// share the login rate limiter.
func (m *Manager) AuthenticateNodeRequest(r *http.Request) (string, bool) {
	if m.IsAuthenticated(r) {
		return m.AuthUserID(r), true
	}
	if !m.secureNodeCredentialTransport(r) {
		return "", false
	}
	username, password, ok := r.BasicAuth()
	if !ok || subtle.ConstantTimeCompare([]byte(username), []byte("admin")) != 1 {
		return "", false
	}
	_, valid := m.verifyLogin(m.clientIP(r), password)
	if !valid {
		return "", false
	}
	return "admin", true
}

func (m *Manager) clientIP(r *http.Request) string {
	if m.trustProxy {
		forwarded := strings.TrimSpace(strings.Split(r.Header.Get("X-Forwarded-For"), ",")[0])
		if ip := net.ParseIP(forwarded); ip != nil {
			return ip.String()
		}
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func (m *Manager) loginLocked(ip string) bool {
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.attempts[ip]
	if a == nil {
		return false
	}
	if now.Before(a.lockedUntil) {
		return true
	}
	kept := a.failures[:0]
	for _, at := range a.failures {
		if now.Sub(at) < loginWindow {
			kept = append(kept, at)
		}
	}
	a.failures = kept
	return false
}

func (m *Manager) pruneLoginAttemptsLocked(now time.Time) {
	for ip, a := range m.attempts {
		kept := a.failures[:0]
		for _, at := range a.failures {
			if now.Sub(at) < loginWindow {
				kept = append(kept, at)
			}
		}
		a.failures = kept
		if len(a.failures) == 0 && !now.Before(a.lockedUntil) {
			delete(m.attempts, ip)
		}
	}
}

func (m *Manager) recordLoginFailure(ip string) {
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.attempts[ip]
	if a == nil {
		m.pruneLoginAttemptsLocked(now)
		if len(m.attempts) >= maxAttemptClients {
			return
		}
		a = &loginAttempts{}
		m.attempts[ip] = a
	}
	a.failures = append(a.failures, now)
	if len(a.failures) >= maxLoginFailures {
		a.lockedUntil = now.Add(loginLockout)
		a.failures = nil
	}
}

func (m *Manager) clearLoginFailures(ip string) {
	m.mu.Lock()
	delete(m.attempts, ip)
	m.mu.Unlock()
}

func validCSRF(s *session, r *http.Request) bool {
	token := r.FormValue("csrf_token")
	return token != "" && s != nil && subtle.ConstantTimeCompare([]byte(token), []byte(s.csrf)) == 1
}

func safeNext(value string) string {
	if value == "" || !strings.HasPrefix(value, "/") || strings.HasPrefix(value, "//") || strings.ContainsAny(value, "\\\r\n") || strings.Contains(strings.ToLower(value), "%5c") {
		return "/"
	}
	u, err := url.Parse(value)
	if err != nil || u.IsAbs() || u.Host != "" {
		return "/"
	}
	return value
}

func passwordForm(title, action, next, csrf, message string) string {
	return `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>` + html.EscapeString(title) + `</title>
<style>body{font-family:system-ui,sans-serif;max-width:26rem;margin:4rem auto;padding:0 1rem}label{display:block;margin:1rem 0}input{width:100%;padding:.5rem}button{padding:.6rem 1rem}.error{color:#9f1d20;background:#fdecec;padding:.7rem;border-radius:.3rem}</style>
</head><body><h1>` + html.EscapeString(title) + `</h1>` + message + `
<form method="post" action="` + html.EscapeString(action) + `">
<input type="hidden" name="csrf_token" value="` + html.EscapeString(csrf) + `">
<input type="hidden" name="next" value="` + html.EscapeString(next) + `">
<label>Password <input name="password" type="password" autocomplete="current-password" required autofocus></label>` +
		`<button type="submit">` + html.EscapeString(title) + `</button></form></body></html>`
}

func errorHTML(message string) string {
	if message == "" {
		return ""
	}
	return `<p class="error">` + html.EscapeString(message) + `</p>`
}

func writeHTML(w http.ResponseWriter, status int, body string) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write([]byte(body))
}

func (m *Manager) verifyLogin(ip, password string) (locked bool, ok bool) {
	m.loginMu.Lock()
	defer m.loginMu.Unlock()
	if m.loginLocked(ip) {
		return true, false
	}
	m.mu.RLock()
	hash := m.passwordHash
	m.mu.RUnlock()
	if bcrypt.CompareHashAndPassword([]byte(hash), []byte(password)) != nil {
		m.recordLoginFailure(ip)
		return false, false
	}
	m.clearLoginFailures(ip)
	return false, true
}

// LoginHandler renders and processes the admin login form.
func (m *Manager) LoginHandler(w http.ResponseWriter, r *http.Request) {
	if !m.secureNodeCredentialTransport(r) {
		http.Error(w, "admin login over plaintext remote HTTP is disabled; use TLS, a trusted HTTPS reverse proxy, loopback, or set NODERUN_ALLOW_INSECURE_HTTP=true only on a trusted network", http.StatusForbidden)
		return
	}
	if m.IsAuthenticated(r) {
		next := r.URL.Query().Get("next")
		if r.Method == http.MethodPost {
			next = r.FormValue("next")
		}
		http.Redirect(w, r, safeNext(next), http.StatusSeeOther)
		return
	}
	_, s, err := m.ensureFormSession(w, r)
	if err != nil {
		http.Error(w, "session error", http.StatusInternalServerError)
		return
	}
	next := safeNext(r.URL.Query().Get("next"))
	if r.Method == http.MethodGet {
		writeHTML(w, http.StatusOK, passwordForm("Log in", LoginPath, next, s.csrf, ""))
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if err := r.ParseForm(); err != nil {
		http.Error(w, "invalid form", http.StatusBadRequest)
		return
	}
	next = safeNext(r.FormValue("next"))
	if !validCSRF(s, r) {
		writeHTML(w, http.StatusForbidden, passwordForm("Log in", LoginPath, next, s.csrf, errorHTML("Invalid CSRF token")))
		return
	}
	locked, ok := m.verifyLogin(m.clientIP(r), r.FormValue("password"))
	if locked {
		writeHTML(w, http.StatusTooManyRequests, passwordForm("Log in", LoginPath, next, s.csrf, errorHTML("Too many failed attempts; try again later")))
		return
	}
	if !ok {
		writeHTML(w, http.StatusUnauthorized, passwordForm("Log in", LoginPath, next, s.csrf, errorHTML("Invalid password")))
		return
	}
	if _, _, err := m.replaceSession(w, r, m.formSessionID(r), true); err != nil {
		http.Error(w, "session error", http.StatusInternalServerError)
		return
	}
	http.Redirect(w, r, next, http.StatusSeeOther)
}

func logoutForm(csrf string) string {
	return `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Log out</title><style>body{font-family:system-ui,sans-serif;max-width:26rem;margin:4rem auto;padding:0 1rem}button{padding:.6rem 1rem}</style></head><body><h1>Log out</h1><form method="post" action="` + LogoutPath + `"><input type="hidden" name="csrf_token" value="` + html.EscapeString(csrf) + `"><button type="submit">Log out</button></form></body></html>`
}

// LogoutHandler renders a CSRF-protected confirmation and ends the session on POST.
func (m *Manager) LogoutHandler(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodGet {
		if !m.IsAuthenticated(r) {
			http.Redirect(w, r, LoginPath, http.StatusSeeOther)
			return
		}
		s, ok := m.getSession(m.cookieSessionID(r))
		if !ok {
			http.Redirect(w, r, LoginPath, http.StatusSeeOther)
			return
		}
		writeHTML(w, http.StatusOK, logoutForm(s.csrf))
		return
	}
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	if err := r.ParseForm(); err != nil {
		http.Error(w, "invalid form", http.StatusBadRequest)
		return
	}
	id := m.cookieSessionID(r)
	s, ok := m.getSession(id)
	if id == "" || !ok || !validCSRF(s, r) {
		http.Error(w, "invalid CSRF token", http.StatusForbidden)
		return
	}
	m.mu.Lock()
	if existing, ok := m.sessions[id]; ok {
		stopSessionTimer(existing)
		delete(m.sessions, id)
	}
	m.mu.Unlock()
	m.closeSessionWebsockets(id)
	http.SetCookie(w, &http.Cookie{Name: m.cookieName, Value: "", Path: "/", MaxAge: -1})
	http.Redirect(w, r, LoginPath, http.StatusSeeOther)
}

func wantsHTML(r *http.Request) bool {
	accept := strings.ToLower(r.Header.Get("Accept"))
	return r.Method == http.MethodGet && !strings.HasPrefix(r.URL.Path, "/api/") && strings.Contains(accept, "text/html")
}

// Unauthorized writes nodeadmin's denial response: browser page loads are
// redirected to the appropriate auth page, while API and non-browser writes
// receive a 401.
func (m *Manager) Unauthorized(w http.ResponseWriter, r *http.Request) {
	if wantsHTML(r) {
		next := url.QueryEscape(r.URL.RequestURI())
		http.Redirect(w, r, LoginPath+"?next="+next, http.StatusSeeOther)
		return
	}
	http.Error(w, "authentication required", http.StatusUnauthorized)
}
