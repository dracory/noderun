// Package auth implements NodeRun's single-admin login and session management.
package auth

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"html"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"golang.org/x/crypto/bcrypt"
)

const (
	passwordFile     = "admin-password"
	sessionCookie    = "noderun_session"
	sessionLifetime  = 12 * time.Hour
	maxLoginFailures = 5
	loginWindow      = time.Minute
	loginLockout     = time.Minute
	minPasswordLen   = 8
	maxSessions      = 1024
	setupTokenFile   = "setup-token"
)

const (
	// LoginPath is the namespaced browser login route. Auth routes live under
	// nodeadmin's reserved API prefix so workflow endpoints at /login, /setup,
	// or /logout remain deployable.
	LoginPath  = "/api/auth/login"
	SetupPath  = "/api/auth/setup"
	LogoutPath = "/api/auth/logout"
)

// Options configures a Manager.
type Options struct {
	DataDir         string
	PasswordHash    string
	InitialPassword string
}

type session struct {
	authenticated bool
	csrf          string
	expiresAt     time.Time
}

type loginAttempts struct {
	failures    []time.Time
	lockedUntil time.Time
}

// Manager owns the single admin credential, in-memory sessions, CSRF tokens,
// and login rate limiting.
type Manager struct {
	dataDir string

	mu           sync.RWMutex
	passwordHash string
	sessions     map[string]*session
	attempts     map[string]*loginAttempts
	setupToken   string

	loginMu sync.Mutex
	setupMu sync.Mutex
}

// NewManager loads the admin credential from the environment override or the
// data directory. InitialPassword is used only when no credential exists yet.
func NewManager(opts Options) (*Manager, error) {
	if opts.DataDir == "" {
		return nil, errors.New("auth: data directory is empty")
	}
	if err := os.MkdirAll(opts.DataDir, 0o700); err != nil {
		return nil, fmt.Errorf("auth: create data directory: %w", err)
	}
	m := &Manager{
		dataDir:  opts.DataDir,
		sessions: map[string]*session{},
		attempts: map[string]*loginAttempts{},
	}

	switch {
	case opts.PasswordHash != "":
		if _, err := bcrypt.Cost([]byte(opts.PasswordHash)); err != nil {
			return nil, fmt.Errorf("auth: NODERUN_ADMIN_PASSWORD_HASH is not a bcrypt hash")
		}
		m.passwordHash = opts.PasswordHash
	default:
		raw, err := os.ReadFile(m.passwordPath())
		switch {
		case err == nil:
			hash := strings.TrimSpace(string(raw))
			if _, err := bcrypt.Cost([]byte(hash)); err != nil {
				return nil, fmt.Errorf("auth: stored admin password hash is invalid")
			}
			m.passwordHash = hash
		case errors.Is(err, os.ErrNotExist):
			if opts.InitialPassword != "" {
				if err := m.ResetPassword(opts.InitialPassword); err != nil {
					return nil, err
				}
			}
		default:
			return nil, fmt.Errorf("auth: read admin password: %w", err)
		}
	}
	if m.passwordHash == "" {
		if err := m.loadOrCreateSetupToken(); err != nil {
			return nil, err
		}
	} else {
		_ = os.Remove(m.setupTokenPath())
	}
	return m, nil
}

func (m *Manager) passwordPath() string {
	return filepath.Join(m.dataDir, passwordFile)
}

func (m *Manager) setupTokenPath() string {
	return filepath.Join(m.dataDir, setupTokenFile)
}

// SetupTokenPath returns the owner-only file containing the first-run setup
// token. The token itself is never logged.
func (m *Manager) SetupTokenPath() string {
	return m.setupTokenPath()
}

func (m *Manager) loadOrCreateSetupToken() error {
	path := m.setupTokenPath()
	raw, err := os.ReadFile(path)
	if err == nil {
		token := strings.TrimSpace(string(raw))
		if len(token) == 64 {
			m.setupToken = token
			return nil
		}
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("auth: read setup token: %w", err)
	}
	token, err := randomToken()
	if err != nil {
		return fmt.Errorf("auth: generate setup token: %w", err)
	}
	if err := os.WriteFile(path, []byte(token), 0o600); err != nil {
		return fmt.Errorf("auth: write setup token: %w", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		return fmt.Errorf("auth: secure setup token permissions: %w", err)
	}
	m.setupToken = token
	return nil
}

func (m *Manager) validSetupToken(value string) bool {
	m.mu.RLock()
	token := m.setupToken
	m.mu.RUnlock()
	return token != "" && subtle.ConstantTimeCompare([]byte(value), []byte(token)) == 1
}

// PasswordConfigured reports whether a password hash exists.
func (m *Manager) PasswordConfigured() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.passwordHash != ""
}

// ResetPassword validates, hashes, and persists a new admin password.
func (m *Manager) ResetPassword(password string) error {
	if len(password) < minPasswordLen {
		return fmt.Errorf("password must be at least %d characters", minPasswordLen)
	}
	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return fmt.Errorf("hash password: %w", err)
	}
	path := m.passwordPath()
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("write admin password: %w", err)
	}
	if _, err := file.Write(hash); err != nil {
		_ = file.Close()
		return fmt.Errorf("write admin password: %w", err)
	}
	if err := file.Close(); err != nil {
		return fmt.Errorf("close admin password: %w", err)
	}
	if err := os.Chmod(path, 0o600); err != nil {
		return fmt.Errorf("secure admin password permissions: %w", err)
	}
	_ = os.Remove(m.setupTokenPath())

	m.mu.Lock()
	m.passwordHash = string(hash)
	m.setupToken = ""
	m.sessions = map[string]*session{}
	m.mu.Unlock()
	return nil
}

func randomToken() (string, error) {
	buf := make([]byte, 32)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf), nil
}

func (m *Manager) cookieSessionID(r *http.Request) string {
	cookie, err := r.Cookie(sessionCookie)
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

func (m *Manager) pruneSessionsLocked(now time.Time) {
	for id, s := range m.sessions {
		if now.After(s.expiresAt) {
			delete(m.sessions, id)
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
			return
		}
		delete(m.sessions, victim)
	}
}

func (m *Manager) createSession(w http.ResponseWriter, r *http.Request) (string, *session, error) {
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
	m.pruneSessionsLocked(time.Now())
	m.sessions[id] = s
	m.mu.Unlock()
	http.SetCookie(w, &http.Cookie{
		Name:     sessionCookie,
		Value:    id,
		Path:     "/",
		HttpOnly: true,
		Secure:   r.TLS != nil,
		SameSite: http.SameSiteLaxMode,
		Expires:  s.expiresAt,
	})
	return id, s, nil
}

func (m *Manager) ensureSession(w http.ResponseWriter, r *http.Request) (string, *session, error) {
	if id := m.cookieSessionID(r); id != "" {
		if s, ok := m.getSession(id); ok {
			return id, s, nil
		}
	}
	return m.createSession(w, r)
}

func (m *Manager) replaceSession(w http.ResponseWriter, r *http.Request, oldID string, authenticated bool) (string, *session, error) {
	m.mu.Lock()
	delete(m.sessions, oldID)
	m.mu.Unlock()
	id, s, err := m.createSession(w, r)
	if err != nil {
		return "", nil, err
	}
	m.mu.Lock()
	s.authenticated = authenticated
	m.mu.Unlock()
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

func clientIP(r *http.Request) string {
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

func (m *Manager) recordLoginFailure(ip string) {
	now := time.Now()
	m.mu.Lock()
	defer m.mu.Unlock()
	a := m.attempts[ip]
	if a == nil {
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

func passwordForm(title, action, next, csrf, message string, confirm bool, setupToken bool) string {
	confirmField := ""
	passwordMinLength := ""
	if confirm {
		confirmField = `<label>Confirm password <input name="confirm" type="password" autocomplete="new-password" required minlength="8"></label>`
		passwordMinLength = ` minlength="8"`
	}
	tokenField := ""
	if setupToken {
		tokenField = `<label>Setup token <input name="setup_token" type="password" autocomplete="off" required></label><p>The setup token is in the owner-only <code>setup-token</code> file in the data directory.</p>`
	}
	return `<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>` + html.EscapeString(title) + `</title>
<style>body{font-family:system-ui,sans-serif;max-width:26rem;margin:4rem auto;padding:0 1rem}label{display:block;margin:1rem 0}input{width:100%;padding:.5rem}button{padding:.6rem 1rem}.error{color:#9f1d20;background:#fdecec;padding:.7rem;border-radius:.3rem}</style>
</head><body><h1>` + html.EscapeString(title) + `</h1>` + message + `
<form method="post" action="` + html.EscapeString(action) + `">
<input type="hidden" name="csrf_token" value="` + html.EscapeString(csrf) + `">
<input type="hidden" name="next" value="` + html.EscapeString(next) + `">
<label>Password <input name="password" type="password" autocomplete="current-password" required` + passwordMinLength + ` autofocus></label>` + confirmField + tokenField + `
<button type="submit">` + html.EscapeString(title) + `</button></form></body></html>`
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
	if !m.PasswordConfigured() {
		http.Redirect(w, r, SetupPath, http.StatusSeeOther)
		return
	}
	if m.IsAuthenticated(r) {
		http.Redirect(w, r, safeNext(r.URL.Query().Get("next")), http.StatusSeeOther)
		return
	}
	_, s, err := m.ensureSession(w, r)
	if err != nil {
		http.Error(w, "session error", http.StatusInternalServerError)
		return
	}
	next := safeNext(r.URL.Query().Get("next"))
	if r.Method == http.MethodGet {
		writeHTML(w, http.StatusOK, passwordForm("Log in", LoginPath, next, s.csrf, "", false, false))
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
		writeHTML(w, http.StatusForbidden, passwordForm("Log in", LoginPath, next, s.csrf, errorHTML("Invalid CSRF token"), false, false))
		return
	}
	locked, ok := m.verifyLogin(clientIP(r), r.FormValue("password"))
	if locked {
		writeHTML(w, http.StatusTooManyRequests, passwordForm("Log in", LoginPath, next, s.csrf, errorHTML("Too many failed attempts; try again later"), false, false))
		return
	}
	if !ok {
		writeHTML(w, http.StatusUnauthorized, passwordForm("Log in", LoginPath, next, s.csrf, errorHTML("Invalid password"), false, false))
		return
	}
	if _, _, err := m.replaceSession(w, r, m.cookieSessionID(r), true); err != nil {
		http.Error(w, "session error", http.StatusInternalServerError)
		return
	}
	http.Redirect(w, r, next, http.StatusSeeOther)
}

// SetupHandler creates the first admin password. It closes once configured.
func (m *Manager) SetupHandler(w http.ResponseWriter, r *http.Request) {
	if m.PasswordConfigured() {
		http.Redirect(w, r, LoginPath, http.StatusSeeOther)
		return
	}
	_, s, err := m.ensureSession(w, r)
	if err != nil {
		http.Error(w, "session error", http.StatusInternalServerError)
		return
	}
	if r.Method == http.MethodGet {
		writeHTML(w, http.StatusOK, passwordForm("Create admin password", SetupPath, "/", s.csrf, "", true, true))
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
	if !validCSRF(s, r) {
		writeHTML(w, http.StatusForbidden, passwordForm("Create admin password", SetupPath, "/", s.csrf, errorHTML("Invalid CSRF token"), true, true))
		return
	}
	if !m.validSetupToken(r.FormValue("setup_token")) {
		writeHTML(w, http.StatusForbidden, passwordForm("Create admin password", SetupPath, "/", s.csrf, errorHTML("Invalid setup token"), true, true))
		return
	}
	password := r.FormValue("password")
	if password != r.FormValue("confirm") {
		writeHTML(w, http.StatusBadRequest, passwordForm("Create admin password", SetupPath, "/", s.csrf, errorHTML("Passwords do not match"), true, true))
		return
	}

	m.setupMu.Lock()
	alreadyConfigured := m.PasswordConfigured()
	var resetErr error
	if !alreadyConfigured {
		resetErr = m.ResetPassword(password)
	}
	m.setupMu.Unlock()
	if alreadyConfigured {
		http.Redirect(w, r, LoginPath, http.StatusSeeOther)
		return
	}
	if resetErr != nil {
		writeHTML(w, http.StatusBadRequest, passwordForm("Create admin password", SetupPath, "/", s.csrf, errorHTML(resetErr.Error()), true, true))
		return
	}
	if _, _, err := m.replaceSession(w, r, m.cookieSessionID(r), true); err != nil {
		http.Error(w, "session error", http.StatusInternalServerError)
		return
	}
	http.Redirect(w, r, "/", http.StatusSeeOther)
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
		_, s, err := m.ensureSession(w, r)
		if err != nil {
			http.Error(w, "session error", http.StatusInternalServerError)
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
	delete(m.sessions, id)
	m.mu.Unlock()
	http.SetCookie(w, &http.Cookie{Name: sessionCookie, Value: "", Path: "/", MaxAge: -1})
	http.Redirect(w, r, LoginPath, http.StatusSeeOther)
}

func wantsHTML(r *http.Request) bool {
	accept := r.Header.Get("Accept")
	return r.Method == http.MethodGet && !strings.HasPrefix(r.URL.Path, "/api/") && !strings.Contains(accept, "application/json")
}

// Unauthorized writes nodeadmin's denial response: browser page loads are
// redirected to the appropriate auth page, while API and non-browser writes
// receive a 401.
func (m *Manager) Unauthorized(w http.ResponseWriter, r *http.Request) {
	if !m.PasswordConfigured() {
		if wantsHTML(r) {
			http.Redirect(w, r, SetupPath, http.StatusSeeOther)
			return
		}
		http.Error(w, "authentication required", http.StatusUnauthorized)
		return
	}
	if wantsHTML(r) {
		next := url.QueryEscape(r.URL.RequestURI())
		http.Redirect(w, r, LoginPath+"?next="+next, http.StatusSeeOther)
		return
	}
	http.Error(w, "authentication required", http.StatusUnauthorized)
}

// ResetPasswordInDataDir replaces the admin password without loading or
// validating any existing credential file. It is used by the recovery CLI.
func ResetPasswordInDataDir(dataDir, password string) error {
	if dataDir == "" {
		return errors.New("auth: data directory is empty")
	}
	if err := os.MkdirAll(dataDir, 0o700); err != nil {
		return fmt.Errorf("auth: create data directory: %w", err)
	}
	m := &Manager{
		dataDir:  dataDir,
		sessions: map[string]*session{},
		attempts: map[string]*loginAttempts{},
	}
	return m.ResetPassword(password)
}
