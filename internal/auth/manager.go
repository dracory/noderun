// Package auth implements NodeRun's single-admin login and session management.
package auth

import (
	"context"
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
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/gofrs/flock"
	"golang.org/x/crypto/bcrypt"
)

const (
	passwordFile      = "admin-password"
	sessionCookie     = "noderun_session"
	sessionLifetime   = 12 * time.Hour
	maxLoginFailures  = 5
	loginWindow       = time.Minute
	loginLockout      = time.Minute
	minPasswordLen    = 8
	maxSessions       = 1024
	maxAttemptClients = 1024
	setupTokenFile    = "setup-token"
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
	SecureCookies   bool
	TrustProxy      bool
	CookieName      string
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
	dataDir string

	mu           sync.RWMutex
	passwordHash string
	sessions     map[string]*session
	attempts     map[string]*loginAttempts
	setupToken   string

	loginMu sync.Mutex
	setupMu sync.Mutex

	secureCookies  bool
	trustProxy     bool
	cookieName     string
	formCookieName string

	wsMu     sync.Mutex
	websocks map[string]map[net.Conn]struct{}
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
	cookieName := opts.CookieName
	if cookieName == "" {
		cookieName = sessionCookie
	}
	m := &Manager{
		dataDir:        opts.DataDir,
		sessions:       map[string]*session{},
		attempts:       map[string]*loginAttempts{},
		secureCookies:  opts.SecureCookies,
		trustProxy:     opts.TrustProxy,
		cookieName:     cookieName,
		formCookieName: cookieName + "_form",
		websocks:       map[string]map[net.Conn]struct{}{},
	}

	switch {
	case opts.PasswordHash != "":
		if !validBcryptHash(opts.PasswordHash) {
			return nil, fmt.Errorf("auth: NODERUN_ADMIN_PASSWORD_HASH is not a valid bcrypt hash")
		}
		m.passwordHash = opts.PasswordHash
	default:
		raw, err := os.ReadFile(m.passwordPath())
		switch {
		case err == nil:
			hash := strings.TrimSpace(string(raw))
			if !validBcryptHash(hash) {
				return nil, fmt.Errorf("auth: stored admin password hash is invalid")
			}
			m.passwordHash = hash
		case errors.Is(err, os.ErrNotExist):
			if opts.InitialPassword != "" {
				if err := m.initializePassword(opts.InitialPassword); err != nil && (!errors.Is(err, os.ErrExist) || !m.PasswordConfigured()) {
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
			if err := os.Chmod(path, 0o600); err != nil {
				return fmt.Errorf("auth: secure setup token permissions: %w", err)
			}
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

func writeTempAdminPasswordFile(path string, data []byte, perm os.FileMode) (string, error) {
	tmp, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+"-*")
	if err != nil {
		return "", fmt.Errorf("create temporary admin password file: %w", err)
	}
	tmpPath := tmp.Name()
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("secure temporary admin password permissions: %w", err)
	}
	if err := verifyFilePermissions(tmp, perm); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("secure temporary admin password permissions: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("write admin password: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("sync admin password: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("close admin password: %w", err)
	}
	return tmpPath, nil
}

func lockAdminPasswordPublication(path string) (*flock.Flock, error) {
	// This is an operating-system file lock rather than a lock directory: if
	// a publisher stops abruptly, the OS releases the lock and future first-run
	// setup is not blocked by an abandoned lock artifact. The separate artifact
	// name also leaves any lock directory created by an intermediate
	// implementation inert.
	initLock := flock.New(path + ".init-flock")
	lockCtx, cancelLock := context.WithTimeout(context.Background(), 10*time.Second)
	locked, err := initLock.TryLockContext(lockCtx, 10*time.Millisecond)
	cancelLock()
	if err != nil {
		_ = initLock.Close()
		return nil, fmt.Errorf("acquire admin password initialization lock: %w", err)
	}
	if !locked {
		_ = initLock.Close()
		return nil, errors.New("publish admin password: initialization lock did not clear")
	}
	return initLock, nil
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	initLock, err := lockAdminPasswordPublication(path)
	if err != nil {
		return err
	}
	defer func() { _ = initLock.Unlock() }()

	tmpPath, err := writeTempAdminPasswordFile(path, data, perm)
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmpPath) }()
	if err := preserveExistingFileOwner(tmpPath, path); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		// Windows does not replace an existing file through rename. The atomic
		// path remains the normal behavior on Unix; this fallback only narrows
		// the replacement window rather than truncating the credential first.
		if removeErr := os.Remove(path); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			return fmt.Errorf("replace admin password: %w", err)
		}
		if retryErr := os.Rename(tmpPath, path); retryErr != nil {
			return fmt.Errorf("replace admin password: %w", retryErr)
		}
	}
	return nil
}

var linkFile = os.Link

func writeFileAtomicOnce(path string, data []byte, perm os.FileMode) error {
	tmpPath, err := writeTempAdminPasswordFile(path, data, perm)
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(tmpPath) }()

	// Serialise cooperating publishers before using the best no-replace
	// primitive the filesystem offers. ResetPassword uses the same lock, so a
	// successful recovery cannot be overwritten by a first startup that checked
	// for the password before the recovery was published.
	initLock, err := lockAdminPasswordPublication(path)
	if err != nil {
		return err
	}
	defer func() { _ = initLock.Unlock() }()

	if _, err := os.Stat(path); err == nil {
		return os.ErrExist
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("check admin password: %w", err)
	}
	if err := linkFile(tmpPath, path); err == nil {
		return nil
	} else if errors.Is(err, os.ErrExist) {
		return os.ErrExist
	}

	// The lock above makes this rename no-clobber among cooperating
	// publishers. Because the temporary file was synced and closed before
	// publication, readers only ever see the complete hash at path.
	if err := os.Rename(tmpPath, path); err != nil {
		if _, statErr := os.Stat(path); statErr == nil {
			return os.ErrExist
		}
		return fmt.Errorf("publish admin password without hard links: %w", err)
	}
	return nil
}

func hashAdminPassword(password string) ([]byte, error) {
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

func (m *Manager) adoptPasswordHash(hash []byte) {
	_ = os.Remove(m.setupTokenPath())
	m.mu.Lock()
	m.passwordHash = string(hash)
	m.setupToken = ""
	for _, s := range m.sessions {
		stopSessionTimer(s)
	}
	m.sessions = map[string]*session{}
	m.mu.Unlock()
	m.closeAllWebsockets()
}

func (m *Manager) adoptPersistedPasswordHash(hash []byte) {
	m.mu.Lock()
	if m.passwordHash != "" {
		m.mu.Unlock()
		return
	}
	m.passwordHash = string(hash)
	m.setupToken = ""
	for _, s := range m.sessions {
		stopSessionTimer(s)
	}
	m.sessions = map[string]*session{}
	m.mu.Unlock()
	_ = os.Remove(m.setupTokenPath())
	m.closeAllWebsockets()
}

func (m *Manager) reconcilePersistedPassword() error {
	if m.PasswordConfigured() {
		return nil
	}
	raw, err := os.ReadFile(m.passwordPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("auth: read admin password: %w", err)
	}
	hash := strings.TrimSpace(string(raw))
	if !validBcryptHash(hash) {
		return errors.New("auth: stored admin password hash is invalid")
	}
	m.adoptPersistedPasswordHash([]byte(hash))
	return nil
}

func (m *Manager) initializePassword(password string) error {
	hash, err := hashAdminPassword(password)
	if err != nil {
		return err
	}
	if err := writeFileAtomicOnce(m.passwordPath(), hash, 0o600); err != nil {
		if errors.Is(err, os.ErrExist) {
			if reconcileErr := m.reconcilePersistedPassword(); reconcileErr != nil {
				return reconcileErr
			}
			if m.PasswordConfigured() {
				return os.ErrExist
			}
		}
		return err
	}
	m.adoptPasswordHash(hash)
	return nil
}

// ResetPassword validates, hashes, and persists a new admin password.
func (m *Manager) ResetPassword(password string) error {
	hash, err := hashAdminPassword(password)
	if err != nil {
		return err
	}
	if err := writeFileAtomic(m.passwordPath(), hash, 0o600); err != nil {
		return err
	}
	m.adoptPasswordHash(hash)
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

func (m *Manager) closeAllWebsockets() {
	m.wsMu.Lock()
	conns := make([]net.Conn, 0)
	for sessionID, set := range m.websocks {
		for conn := range set {
			conns = append(conns, conn)
		}
		delete(m.websocks, sessionID)
	}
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
	if err := m.reconcilePersistedPassword(); err != nil {
		http.Error(w, "stored credential error", http.StatusInternalServerError)
		return
	}
	if !m.PasswordConfigured() {
		http.Redirect(w, r, SetupPath, http.StatusSeeOther)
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
	locked, ok := m.verifyLogin(m.clientIP(r), r.FormValue("password"))
	if locked {
		writeHTML(w, http.StatusTooManyRequests, passwordForm("Log in", LoginPath, next, s.csrf, errorHTML("Too many failed attempts; try again later"), false, false))
		return
	}
	if !ok {
		writeHTML(w, http.StatusUnauthorized, passwordForm("Log in", LoginPath, next, s.csrf, errorHTML("Invalid password"), false, false))
		return
	}
	if _, _, err := m.replaceSession(w, r, m.formSessionID(r), true); err != nil {
		http.Error(w, "session error", http.StatusInternalServerError)
		return
	}
	http.Redirect(w, r, next, http.StatusSeeOther)
}

// SetupHandler creates the first admin password. It closes once configured.
func (m *Manager) SetupHandler(w http.ResponseWriter, r *http.Request) {
	if err := m.reconcilePersistedPassword(); err != nil {
		http.Error(w, "stored credential error", http.StatusInternalServerError)
		return
	}
	if m.PasswordConfigured() {
		http.Redirect(w, r, LoginPath, http.StatusSeeOther)
		return
	}
	_, s, err := m.ensureFormSession(w, r)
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
		resetErr = m.initializePassword(password)
	}
	m.setupMu.Unlock()
	if alreadyConfigured || errors.Is(resetErr, os.ErrExist) {
		http.Redirect(w, r, LoginPath, http.StatusSeeOther)
		return
	}
	if resetErr != nil {
		writeHTML(w, http.StatusBadRequest, passwordForm("Create admin password", SetupPath, "/", s.csrf, errorHTML(resetErr.Error()), true, true))
		return
	}
	if _, _, err := m.replaceSession(w, r, m.formSessionID(r), true); err != nil {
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
	if err := m.reconcilePersistedPassword(); err != nil {
		http.Error(w, "stored credential error", http.StatusInternalServerError)
		return
	}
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
