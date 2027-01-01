package auth

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/gofrs/flock"
	"time"

	"golang.org/x/crypto/bcrypt"
)

const testPassword = "correct-horse"

func newTestManager(t *testing.T) *Manager {
	t.Helper()
	m, err := NewManager(Options{DataDir: t.TempDir(), InitialPassword: testPassword})
	if err != nil {
		t.Fatalf("NewManager failed: %v", err)
	}
	return m
}

func csrfFromLogin(t *testing.T, client *http.Client, base string) string {
	t.Helper()
	resp, err := client.Get(base + "/login")
	if err != nil {
		t.Fatalf("GET /login failed: %v", err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	match := regexp.MustCompile(`name="csrf_token" value="([^"]+)"`).FindSubmatch(body)
	if len(match) != 2 {
		t.Fatalf("missing csrf token in %s", body)
	}
	return string(match[1])
}

func TestLoginRequiresCSRFAndCreatesAuthenticatedSession(t *testing.T) {
	m := newTestManager(t)
	server := httptest.NewServer(http.HandlerFunc(m.LoginHandler))
	defer server.Close()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	client := server.Client()
	client.Jar = jar
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }

	csrf := csrfFromLogin(t, client, server.URL)
	resp, err := client.PostForm(server.URL, url.Values{"password": {testPassword}})
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("login without CSRF status = %d, want 403", resp.StatusCode)
	}

	resp, err = client.PostForm(server.URL, url.Values{
		"csrf_token": {csrf},
		"password":   {testPassword},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("login status = %d, want 303", resp.StatusCode)
	}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	for _, cookie := range jar.Cookies(mustParseURL(t, server.URL)) {
		req.AddCookie(cookie)
	}
	if !m.IsAuthenticated(req) {
		t.Fatal("session is not authenticated after login")
	}
}

func mustParseURL(t *testing.T, raw string) *url.URL {
	t.Helper()
	u, err := url.Parse(raw)
	if err != nil {
		t.Fatal(err)
	}
	return u
}

func TestLoginRateLimit(t *testing.T) {
	m := newTestManager(t)
	server := httptest.NewServer(http.HandlerFunc(m.LoginHandler))
	defer server.Close()
	jar, _ := cookiejar.New(nil)
	client := server.Client()
	client.Jar = jar
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }
	csrf := csrfFromLogin(t, client, server.URL)

	var last int
	for i := 0; i < maxLoginFailures+1; i++ {
		resp, err := client.PostForm(server.URL, url.Values{
			"csrf_token": {csrf},
			"password":   {"wrong-password"},
		})
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		last = resp.StatusCode
	}
	if last != http.StatusTooManyRequests {
		t.Fatalf("final failed-login status = %d, want 429", last)
	}
}

func TestPasswordFileIsOwnerOnlyAndHashIsBcrypt(t *testing.T) {
	dir := t.TempDir()
	_, err := NewManager(Options{DataDir: dir, InitialPassword: testPassword})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, passwordFile))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(string(raw), "$2") {
		t.Fatalf("password file does not contain a bcrypt hash")
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(filepath.Join(dir, passwordFile))
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("password permissions = %o, want 600", info.Mode().Perm())
		}
	}
}

func TestIsLoopbackHost(t *testing.T) {
	t.Parallel()
	for _, host := range []string{"127.0.0.1", "::1", "localhost"} {
		if !IsLoopbackHost(host) {
			t.Errorf("%s should be loopback", host)
		}
	}
	for _, host := range []string{"", "0.0.0.0", "::", "192.0.2.1"} {
		if IsLoopbackHost(host) {
			t.Errorf("%s should not be loopback", host)
		}
	}
}

func TestSetupRequiresOwnerOnlyTokenAndRemovesIt(t *testing.T) {
	dir := t.TempDir()
	m, err := NewManager(Options{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	tokenPath := filepath.Join(dir, setupTokenFile)
	raw, err := os.ReadFile(tokenPath)
	if err != nil {
		t.Fatalf("setup token was not created: %v", err)
	}
	if runtime.GOOS != "windows" {
		info, err := os.Stat(tokenPath)
		if err != nil {
			t.Fatal(err)
		}
		if info.Mode().Perm() != 0o600 {
			t.Fatalf("setup token permissions = %o, want 600", info.Mode().Perm())
		}
	}

	server := httptest.NewServer(http.HandlerFunc(m.SetupHandler))
	defer server.Close()
	jar, _ := cookiejar.New(nil)
	client := server.Client()
	client.Jar = jar
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := client.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	match := regexp.MustCompile(`name="csrf_token" value="([^"]+)"`).FindSubmatch(body)
	if len(match) != 2 {
		t.Fatalf("setup form missing csrf token: %s", body)
	}
	csrf := string(match[1])

	resp, err = client.PostForm(server.URL, url.Values{
		"csrf_token": {csrf},
		"password":   {"first-password"},
		"confirm":    {"first-password"},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("setup without token status = %d, want 403", resp.StatusCode)
	}

	resp, err = client.PostForm(server.URL, url.Values{
		"csrf_token":  {csrf},
		"password":    {"first-password"},
		"confirm":     {"first-password"},
		"setup_token": {strings.TrimSpace(string(raw))},
	})
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusSeeOther {
		t.Fatalf("setup with token status = %d, want 303", resp.StatusCode)
	}
	if !m.PasswordConfigured() {
		t.Fatal("password is not configured after setup")
	}
	if _, err := os.Stat(tokenPath); !os.IsNotExist(err) {
		t.Fatalf("setup token still exists after setup: %v", err)
	}
}

func TestLoginFormDoesNotRejectShortConfiguredPasswordsInBrowser(t *testing.T) {
	m := newTestManager(t)
	server := httptest.NewServer(http.HandlerFunc(m.LoginHandler))
	defer server.Close()
	resp, err := server.Client().Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), `name="password" type="password" autocomplete="current-password" required minlength`) {
		t.Fatal("login form applies the creation-only minimum password length")
	}
}

func TestSafeNextRejectsBackslashAndExternalRedirects(t *testing.T) {
	t.Parallel()
	for _, value := range []string{`\\evil.example`, `/\\evil.example`, `//evil.example`, "/%5cevil.example", "/%5Cevil.example", "https://evil.example"} {
		if got := safeNext(value); got != "/" {
			t.Errorf("safeNext(%q) = %q, want /", value, got)
		}
	}
	if got := safeNext("/editor?x=1"); got != "/editor?x=1" {
		t.Errorf("safeNext rejected local path: %q", got)
	}
}

func TestLogoutRequiresPostAndCSRF(t *testing.T) {
	m := newTestManager(t)
	recorder := httptest.NewRecorder()
	bootRequest := httptest.NewRequest(http.MethodGet, "/", nil)
	id, s, err := m.createSession(recorder, bootRequest, m.cookieName)
	if err != nil {
		t.Fatal(err)
	}
	s.authenticated = true

	newRequest := func(method string, values url.Values) *http.Request {
		var body *strings.Reader
		if values != nil {
			body = strings.NewReader(values.Encode())
		} else {
			body = strings.NewReader("")
		}
		req := httptest.NewRequest(method, LogoutPath, body)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		req.AddCookie(&http.Cookie{Name: sessionCookie, Value: id})
		return req
	}

	rec := httptest.NewRecorder()
	m.LogoutHandler(rec, newRequest(http.MethodGet, nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET logout status = %d, want confirmation form", rec.Code)
	}
	if _, ok := m.getSession(id); !ok {
		t.Fatal("GET logout revoked the session")
	}

	rec = httptest.NewRecorder()
	m.LogoutHandler(rec, newRequest(http.MethodPost, url.Values{}))
	if rec.Code != http.StatusForbidden {
		t.Fatalf("POST logout without CSRF status = %d, want 403", rec.Code)
	}
	if _, ok := m.getSession(id); !ok {
		t.Fatal("POST logout without CSRF revoked the session")
	}

	rec = httptest.NewRecorder()
	m.LogoutHandler(rec, newRequest(http.MethodPost, url.Values{"csrf_token": {s.csrf}}))
	if rec.Code != http.StatusSeeOther {
		t.Fatalf("POST logout with CSRF status = %d, want 303", rec.Code)
	}
	if _, ok := m.getSession(id); ok {
		t.Fatal("POST logout with CSRF did not revoke the session")
	}
}

func TestUnauthorizedBeforeSetupReturns401ForAPI(t *testing.T) {
	m, err := NewManager(Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/workflow-fetch-all", nil)
	rec := httptest.NewRecorder()
	m.Unauthorized(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("API status before setup = %d, want 401", rec.Code)
	}
}

func TestSessionStoreIsBounded(t *testing.T) {
	m := newTestManager(t)
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	for i := 0; i < maxSessions+10; i++ {
		if _, _, err := m.createSession(httptest.NewRecorder(), req, m.cookieName); err != nil {
			t.Fatal(err)
		}
	}
	m.mu.RLock()
	count := len(m.sessions)
	m.mu.RUnlock()
	if count > maxSessions {
		t.Fatalf("session count = %d, want at most %d", count, maxSessions)
	}
}

func TestConcurrentLoginFailuresAreThrottled(t *testing.T) {
	m := newTestManager(t)
	server := httptest.NewServer(http.HandlerFunc(m.LoginHandler))
	defer server.Close()
	jar, _ := cookiejar.New(nil)
	client := server.Client()
	client.Jar = jar
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }
	csrf := csrfFromLogin(t, client, server.URL)

	statuses := make(chan int, maxLoginFailures+1)
	for i := 0; i < maxLoginFailures+1; i++ {
		go func() {
			resp, err := server.Client().PostForm(server.URL, url.Values{
				"csrf_token": {csrf},
				"password":   {"wrong-password"},
			})
			if err != nil {
				statuses <- 0
				return
			}
			_ = resp.Body.Close()
			statuses <- resp.StatusCode
		}()
	}
	tooMany := 0
	for i := 0; i < maxLoginFailures+1; i++ {
		if <-statuses == http.StatusTooManyRequests {
			tooMany++
		}
	}
	if tooMany == 0 {
		t.Fatal("concurrent wrong-password attempts were not throttled")
	}
}

func TestTruncatedBcryptHashIsRejected(t *testing.T) {
	hash, err := bcrypt.GenerateFromPassword([]byte(testPassword), bcrypt.DefaultCost)
	if err != nil {
		t.Fatal(err)
	}
	if len(hash) != 60 {
		t.Fatalf("bcrypt hash length = %d, want 60", len(hash))
	}
	if _, err := NewManager(Options{DataDir: t.TempDir(), PasswordHash: string(hash)}); err != nil {
		t.Fatalf("valid bcrypt hash rejected: %v", err)
	}
	if _, err := NewManager(Options{DataDir: t.TempDir(), PasswordHash: string(hash[:len(hash)-1])}); err == nil {
		t.Fatal("truncated bcrypt hash accepted")
	}

	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, passwordFile), hash[:len(hash)-1], 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewManager(Options{DataDir: dir}); err == nil {
		t.Fatal("truncated stored bcrypt hash accepted")
	}
}

func TestSessionCookieNameSeparatesSameHostPorts(t *testing.T) {
	first := SessionCookieName("http://localhost:8080")
	second := SessionCookieName("http://localhost:9090")
	if first == sessionCookie || second == sessionCookie {
		t.Fatal("configured instances should not use the shared default cookie name")
	}
	if first == second {
		t.Fatalf("cookie name %q is shared across ports", first)
	}
	if SessionCookieName("https://example.test") != SessionCookieName("https://example.test:443") {
		t.Fatal("explicit and default HTTPS ports should use the same instance cookie")
	}
}

func TestSecureCookieForDirectTLSConfigAndTrustedProxy(t *testing.T) {
	newRequest := func() *http.Request {
		return httptest.NewRequest(http.MethodGet, "http://localhost/", nil)
	}
	m := newTestManager(t)
	m.secureCookies = true
	rec := httptest.NewRecorder()
	if _, _, err := m.createSession(rec, newRequest(), m.cookieName); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(rec.Header().Get("Set-Cookie"), "Secure") {
		t.Fatalf("secure-cookie config did not mark cookie: %s", rec.Header().Get("Set-Cookie"))
	}

	m = newTestManager(t)
	m.trustProxy = true
	req := newRequest()
	req.Header.Set("X-Forwarded-Proto", "https")
	rec = httptest.NewRecorder()
	if _, _, err := m.createSession(rec, req, m.cookieName); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(rec.Header().Get("Set-Cookie"), "Secure") {
		t.Fatalf("trusted forwarded TLS did not mark cookie: %s", rec.Header().Get("Set-Cookie"))
	}
}

func TestTrustedProxyControlsLoginRateLimitIdentity(t *testing.T) {
	m := newTestManager(t)
	req := httptest.NewRequest(http.MethodPost, "http://localhost/", nil)
	req.RemoteAddr = "10.0.0.1:1234"
	req.Header.Set("X-Forwarded-For", "198.51.100.10, 10.0.0.1")
	if got := m.clientIP(req); got != "10.0.0.1" {
		t.Fatalf("untrusted client IP = %q, want remote address", got)
	}
	m.trustProxy = true
	if got := m.clientIP(req); got != "198.51.100.10" {
		t.Fatalf("trusted client IP = %q, want forwarded address", got)
	}
}

func TestCloseSessionWebsockets(t *testing.T) {
	m := newTestManager(t)
	server, client := net.Pipe()
	defer func() { _ = client.Close() }()
	_ = m.TrackWebsocket("session-id", server)
	m.closeSessionWebsockets("session-id")
	_ = server.SetReadDeadline(time.Now().Add(time.Second))
	_, err := bufio.NewReader(client).ReadByte()
	if err == nil {
		t.Fatal("tracked websocket connection remained open")
	}
}

func TestWantsHTMLRequiresExplicitHTMLAccept(t *testing.T) {
	tests := []struct {
		name   string
		accept string
		want   bool
	}{
		{name: "empty", accept: "", want: false},
		{name: "wildcard", accept: "*/*", want: false},
		{name: "json", accept: "application/json", want: false},
		{name: "html", accept: "text/html,application/xhtml+xml", want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/hook", nil)
			if tt.accept != "" {
				req.Header.Set("Accept", tt.accept)
			}
			if got := wantsHTML(req); got != tt.want {
				t.Fatalf("wantsHTML() = %v, want %v", got, tt.want)
			}
		})
	}
}

func TestExistingSetupTokenPermissionsAreTightened(t *testing.T) {
	dataDir := t.TempDir()
	token := strings.Repeat("a", 64)
	path := filepath.Join(dataDir, setupTokenFile)
	if err := os.WriteFile(path, []byte(token), 0o644); err != nil {
		t.Fatal(err)
	}
	m, err := NewManager(Options{DataDir: dataDir})
	if err != nil {
		t.Fatal(err)
	}
	if !m.validSetupToken(token) {
		t.Fatal("existing setup token was not preserved")
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := info.Mode().Perm(); got != 0o600 {
		t.Fatalf("setup token mode = %o, want 600", got)
	}
}

func TestFailedLoginClientRecordsAreBounded(t *testing.T) {
	m := newTestManager(t)
	for i := 0; i < maxAttemptClients+25; i++ {
		m.recordLoginFailure(fmt.Sprintf("192.0.2.%d", i%256) + fmt.Sprintf(":%d", i))
	}
	m.mu.RLock()
	count := len(m.attempts)
	m.mu.RUnlock()
	if count > maxAttemptClients {
		t.Fatalf("login attempt records = %d, want at most %d", count, maxAttemptClients)
	}
}

func TestBcryptHashValidationRejectsInvalidPayloadCharacters(t *testing.T) {
	hash, err := bcrypt.GenerateFromPassword([]byte(testPassword), bcrypt.DefaultCost)
	if err != nil {
		t.Fatal(err)
	}
	if !validBcryptHash(string(hash)) {
		t.Fatal("generated bcrypt hash rejected")
	}
	mutated := []byte(string(hash))
	mutated[20] = '!'
	if validBcryptHash(string(mutated)) {
		t.Fatal("hash with invalid payload character accepted")
	}
}

func TestResetPasswordRejectsNewlines(t *testing.T) {
	m := newTestManager(t)
	if err := m.ResetPassword("password-with-newline\n"); err == nil {
		t.Fatal("password containing newline accepted")
	}
}

func TestSessionCookieUsesStrictSameSite(t *testing.T) {
	m := newTestManager(t)
	server := httptest.NewServer(http.HandlerFunc(m.LoginHandler))
	defer server.Close()
	jar, err := cookiejar.New(nil)
	if err != nil {
		t.Fatal(err)
	}
	client := server.Client()
	client.Jar = jar
	client.CheckRedirect = func(req *http.Request, via []*http.Request) error { return http.ErrUseLastResponse }
	csrf := csrfFromLogin(t, client, server.URL)
	resp, err := client.PostForm(server.URL, url.Values{"csrf_token": {csrf}, "password": {testPassword}})
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	if !strings.Contains(resp.Header.Get("Set-Cookie"), "SameSite=Strict") {
		t.Fatalf("Set-Cookie = %q, want SameSite=Strict", resp.Header.Get("Set-Cookie"))
	}
}

func TestInitializePasswordDoesNotClobberExistingCredential(t *testing.T) {
	m, err := NewManager(Options{DataDir: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	existing, err := bcrypt.GenerateFromPassword([]byte("existing-password"), bcrypt.DefaultCost)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(m.passwordPath(), existing, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := m.initializePassword("replacement-password"); !errors.Is(err, os.ErrExist) {
		t.Fatalf("initializePassword error = %v, want os.ErrExist", err)
	}
	contents, err := os.ReadFile(m.passwordPath())
	if err != nil {
		t.Fatal(err)
	}
	if string(contents) != string(existing) {
		t.Fatalf("password file = %q, want existing credential", contents)
	}
	if !m.PasswordConfigured() {
		t.Fatal("existing credential was not adopted")
	}
}

func TestAnonymousLoginFormUsesSeparateCookie(t *testing.T) {
	m := newTestManager(t)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/login", nil)
	m.LoginHandler(rec, req)
	cookies := rec.Result().Cookies()
	formCookie := false
	for _, cookie := range cookies {
		if cookie.Name == m.cookieName {
			t.Fatalf("login form replaced authenticated cookie: %+v", cookie)
		}
		if cookie.Name == m.formCookieName {
			formCookie = true
		}
	}
	if !formCookie {
		t.Fatal("login form did not set its anonymous form cookie")
	}
}

func TestTrackWebsocketRejectsRevokedSession(t *testing.T) {
	m := newTestManager(t)
	serverConn, clientConn := net.Pipe()
	defer func() { _ = clientConn.Close() }()
	m.TrackWebsocket("missing-session", serverConn)
	m.wsMu.Lock()
	tracked := len(m.websocks)
	m.wsMu.Unlock()
	if tracked != 0 {
		t.Fatalf("revoked session tracked %d websocket groups", tracked)
	}
	_ = serverConn.Close()
}

func TestAuthenticatedLoginPostPreservesFormDestination(t *testing.T) {
	m := newTestManager(t)
	bootRec := httptest.NewRecorder()
	bootReq := httptest.NewRequest(http.MethodGet, "/", nil)
	id, s, err := m.createSession(bootRec, bootReq, m.cookieName)
	if err != nil {
		t.Fatal(err)
	}
	s.authenticated = true
	form := url.Values{"next": {"/dashboard?tab=flows"}}
	req := httptest.NewRequest(http.MethodPost, "/login", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.AddCookie(&http.Cookie{Name: m.cookieName, Value: id})
	rec := httptest.NewRecorder()
	m.LoginHandler(rec, req)
	if location := rec.Header().Get("Location"); location != "/dashboard?tab=flows" {
		t.Fatalf("Location = %q, want form destination", location)
	}
}

func TestLosingInitialPasswordPublisherAdoptsWinningHash(t *testing.T) {
	dir := t.TempDir()
	winner, err := NewManager(Options{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	loser, err := NewManager(Options{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := winner.initializePassword("winner-password"); err != nil {
		t.Fatal(err)
	}
	if err := loser.initializePassword("loser-password"); !errors.Is(err, os.ErrExist) {
		t.Fatalf("losing initializePassword error = %v, want os.ErrExist", err)
	}
	if !loser.PasswordConfigured() {
		t.Fatal("losing manager did not adopt the persisted password")
	}
	managerHash := func(m *Manager) string {
		m.mu.RLock()
		defer m.mu.RUnlock()
		return m.passwordHash
	}
	if managerHash(winner) != managerHash(loser) {
		t.Fatal("managers sharing one data directory use different password hashes")
	}
	locked, ok := loser.verifyLogin("127.0.0.1", "winner-password")
	if locked || !ok {
		t.Fatalf("winner password rejected by losing manager (locked=%v ok=%v)", locked, ok)
	}
}

func TestUnconfiguredSetupReconcilesPasswordCreatedByAnotherInstance(t *testing.T) {
	dir := t.TempDir()
	first, err := NewManager(Options{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	second, err := NewManager(Options{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if err := first.initializePassword("shared-password"); err != nil {
		t.Fatal(err)
	}

	recorder := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, SetupPath, nil)
	second.SetupHandler(recorder, req)
	if recorder.Code != http.StatusSeeOther {
		t.Fatalf("setup status = %d, want redirect to login", recorder.Code)
	}
	if location := recorder.Header().Get("Location"); location != LoginPath {
		t.Fatalf("setup redirect = %q, want %q", location, LoginPath)
	}
	if !second.PasswordConfigured() {
		t.Fatal("second instance did not adopt the persisted password")
	}

	recorder = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, LoginPath, nil)
	second.LoginHandler(recorder, req)
	if recorder.Code != http.StatusOK {
		t.Fatalf("login status = %d, want the login form instead of a setup redirect", recorder.Code)
	}
}

func TestWriteFileAtomicOnceFallsBackWhenHardLinksFail(t *testing.T) {
	oldLinkFile := linkFile
	linkFile = func(_, _ string) error { return errors.New("hard links unsupported") }
	defer func() { linkFile = oldLinkFile }()

	dir := t.TempDir()
	path := filepath.Join(dir, passwordFile)
	first := []byte("first-hash")
	second := []byte("second-hash")
	results := make(chan error, 2)
	go func() { results <- writeFileAtomicOnce(path, first, 0o600) }()
	go func() { results <- writeFileAtomicOnce(path, second, 0o600) }()
	exists := 0
	for i := 0; i < 2; i++ {
		err := <-results
		if errors.Is(err, os.ErrExist) {
			exists++
			continue
		}
		if err != nil {
			t.Fatalf("writeFileAtomicOnce fallback failed: %v", err)
		}
	}
	if exists != 1 {
		t.Fatalf("os.ErrExist results = %d, want exactly one losing publisher", exists)
	}
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(contents) != string(first) && string(contents) != string(second) {
		t.Fatalf("password contents = %q, want one complete candidate", contents)
	}
	probe := flock.New(path + ".init-flock")
	locked, err := probe.TryLock()
	if err != nil || !locked {
		t.Fatalf("initialization file lock was not released after publication: locked=%v err=%v", locked, err)
	}
	if err := probe.Unlock(); err != nil {
		t.Fatal(err)
	}
}

func TestResetWinsAgainstPausedFirstStartupPublication(t *testing.T) {
	oldLinkFile := linkFile
	defer func() { linkFile = oldLinkFile }()

	dir := t.TempDir()
	path := filepath.Join(dir, passwordFile)
	enteredPublication := make(chan struct{})
	releasePublication := make(chan struct{})
	var closeOnce sync.Once
	linkFile = func(_, _ string) error {
		closeOnce.Do(func() { close(enteredPublication) })
		<-releasePublication
		return errors.New("hard links unsupported")
	}

	startupResult := make(chan error, 1)
	go func() {
		startupResult <- writeFileAtomicOnce(path, []byte("startup-hash"), 0o600)
	}()
	<-enteredPublication

	resetResult := make(chan error, 1)
	go func() {
		resetResult <- writeFileAtomic(path, []byte("reset-hash"), 0o600)
	}()
	select {
	case err := <-resetResult:
		close(releasePublication)
		t.Fatalf("reset completed while first startup held the publication lock: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	close(releasePublication)
	if err := <-startupResult; err != nil {
		t.Fatalf("first startup publication failed: %v", err)
	}
	if err := <-resetResult; err != nil {
		t.Fatalf("reset publication failed: %v", err)
	}
	contents, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(contents) != "reset-hash" {
		t.Fatalf("password contents = %q, want recovered password", contents)
	}
}

func TestWriteFileAtomicOnceIgnoresLegacyLockDirectory(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, passwordFile)
	if err := os.Mkdir(path+".init-lock", 0o700); err != nil {
		t.Fatal(err)
	}
	if err := writeFileAtomicOnce(path, []byte("hash"), 0o600); err != nil {
		t.Fatalf("legacy lock directory blocked publication: %v", err)
	}
}
