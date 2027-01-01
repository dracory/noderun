package auth

import (
	"bufio"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"

	"golang.org/x/crypto/bcrypt"
)

const testPassword = "correct-horse"

// Generated for testPassword with bcrypt.DefaultCost.
const testPasswordHash = "$2a$10$R6UU6BJisN4V0hbvvT5PSuW5u/wCbPxeKi6u29.AxBpa2ohNwbaqO"

func newTestManager(t *testing.T) *Manager {
	t.Helper()
	m, err := NewManager(Options{PasswordHash: testPasswordHash})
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

func TestAuthenticateNodeRequestAcceptsBasicAdmin(t *testing.T) {
	m := newTestManager(t)
	req := httptest.NewRequest(http.MethodPost, "/upload", nil)
	req.RemoteAddr = "127.0.0.1:43210"
	req.SetBasicAuth("admin", testPassword)
	user, ok := m.AuthenticateNodeRequest(req)
	if !ok || user != "admin" {
		t.Fatalf("AuthenticateNodeRequest = (%q, %v), want admin true", user, ok)
	}
}

func TestAuthenticateNodeRequestRejectsBasicAdminOnPlaintextRemote(t *testing.T) {
	m := newTestManager(t)
	req := httptest.NewRequest(http.MethodPost, "/upload", nil)
	req.RemoteAddr = "192.0.2.10:43210"
	req.SetBasicAuth("admin", testPassword)
	if user, ok := m.AuthenticateNodeRequest(req); ok {
		t.Fatalf("plaintext remote AuthenticateNodeRequest = (%q, true), want false", user)
	}

	req.TLS = &tls.ConnectionState{}
	if user, ok := m.AuthenticateNodeRequest(req); !ok || user != "admin" {
		t.Fatalf("TLS AuthenticateNodeRequest = (%q, %v), want admin true", user, ok)
	}
}

func TestAuthenticateNodeRequestRejectsProxiedPlaintextLoopback(t *testing.T) {
	m := newTestManager(t)
	req := httptest.NewRequest(http.MethodPost, "/upload", nil)
	req.RemoteAddr = "127.0.0.1:43210"
	req.Header.Set("X-Forwarded-Proto", "http")
	req.SetBasicAuth("admin", testPassword)
	if user, ok := m.AuthenticateNodeRequest(req); ok {
		t.Fatalf("proxied plaintext AuthenticateNodeRequest = (%q, true), want false", user)
	}
}

func TestAuthenticateNodeRequestAcceptsTrustedForwardedHTTPS(t *testing.T) {
	m := newTestManager(t)
	req := httptest.NewRequest(http.MethodPost, "/upload", nil)
	req.RemoteAddr = "192.0.2.10:43210"
	req.Header.Set("X-Forwarded-Proto", "https")
	req.SetBasicAuth("admin", testPassword)
	if user, ok := m.AuthenticateNodeRequest(req); ok {
		t.Fatalf("untrusted forwarded HTTPS AuthenticateNodeRequest = (%q, true), want false", user)
	}

	m.trustProxy = true
	if user, ok := m.AuthenticateNodeRequest(req); !ok || user != "admin" {
		t.Fatalf("trusted forwarded HTTPS AuthenticateNodeRequest = (%q, %v), want admin true", user, ok)
	}
}

func TestAuthenticateNodeRequestTrustedProxyFrontendPlaintextWinsOverBackendTLS(t *testing.T) {
	m := newTestManager(t)
	m.trustProxy = true
	req := httptest.NewRequest(http.MethodPost, "/upload", nil)
	req.RemoteAddr = "192.0.2.10:43210"
	req.TLS = &tls.ConnectionState{}
	req.Header.Set("X-Forwarded-Proto", "http")
	req.SetBasicAuth("admin", testPassword)
	if user, ok := m.AuthenticateNodeRequest(req); ok {
		t.Fatalf("frontend-plaintext reencrypted AuthenticateNodeRequest = (%q, true), want false", user)
	}
	if m.HTTPAuthChallengeAllowed(req) {
		t.Fatal("frontend-plaintext reencrypted transport must not allow a Basic challenge")
	}
}

func TestAuthenticateNodeRequestRejectsBadBasicCredentials(t *testing.T) {
	m := newTestManager(t)
	for _, credentials := range [][2]string{
		{"admin", "wrong-password"},
		{"other", testPassword},
	} {
		req := httptest.NewRequest(http.MethodPost, "/upload", nil)
		req.RemoteAddr = "127.0.0.1:43210"
		req.SetBasicAuth(credentials[0], credentials[1])
		if user, ok := m.AuthenticateNodeRequest(req); ok {
			t.Fatalf("AuthenticateNodeRequest(%q) = (%q, true), want false", credentials[0], user)
		}
	}
}

func TestHTTPAuthChallengeAllowedMatchesCredentialTransportPolicy(t *testing.T) {
	m := newTestManager(t)

	directLoopback := httptest.NewRequest(http.MethodPost, "/upload", nil)
	directLoopback.RemoteAddr = "127.0.0.1:43210"
	if !m.HTTPAuthChallengeAllowed(directLoopback) {
		t.Fatal("direct loopback should allow a Basic challenge")
	}

	plaintextRemote := httptest.NewRequest(http.MethodPost, "/upload", nil)
	plaintextRemote.RemoteAddr = "192.0.2.10:43210"
	if m.HTTPAuthChallengeAllowed(plaintextRemote) {
		t.Fatal("plaintext remote transport must not allow a Basic challenge")
	}

	proxiedLoopback := httptest.NewRequest(http.MethodPost, "/upload", nil)
	proxiedLoopback.RemoteAddr = "127.0.0.1:43210"
	proxiedLoopback.Header.Set("X-Forwarded-Proto", "http")
	if m.HTTPAuthChallengeAllowed(proxiedLoopback) {
		t.Fatal("proxied plaintext transport must not allow a Basic challenge")
	}

	m.trustProxy = true
	proxiedLoopback.Header.Set("X-Forwarded-Proto", "https")
	if !m.HTTPAuthChallengeAllowed(proxiedLoopback) {
		t.Fatal("trusted HTTPS proxy hop should allow a Basic challenge")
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
	if _, err := NewManager(Options{PasswordHash: string(hash)}); err != nil {
		t.Fatalf("valid bcrypt hash rejected: %v", err)
	}
	if _, err := NewManager(Options{PasswordHash: string(hash[:len(hash)-1])}); err == nil {
		t.Fatal("truncated bcrypt hash accepted")
	}

}

func TestPasswordHashIsRequired(t *testing.T) {
	if _, err := NewManager(Options{}); err == nil {
		t.Fatal("empty admin password hash accepted")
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

func TestSecureCookieExplicitOverride(t *testing.T) {
	m := newTestManager(t)
	m.secureCookies = false
	m.secureCookiesConfigured = true
	req := httptest.NewRequest(http.MethodGet, "https://localhost/", nil)
	req.TLS = &tls.ConnectionState{}
	rec := httptest.NewRecorder()
	if _, _, err := m.createSession(rec, req, m.cookieName); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(rec.Header().Get("Set-Cookie"), "Secure") {
		t.Fatalf("explicit false did not suppress Secure: %s", rec.Header().Get("Set-Cookie"))
	}

	m = newTestManager(t)
	m.secureCookies = true
	m.secureCookiesConfigured = true
	req = httptest.NewRequest(http.MethodGet, "http://localhost/", nil)
	rec = httptest.NewRecorder()
	if _, _, err := m.createSession(rec, req, m.cookieName); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(rec.Header().Get("Set-Cookie"), "Secure") {
		t.Fatalf("explicit true did not mark cookie Secure: %s", rec.Header().Get("Set-Cookie"))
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

func TestLoginTransportPolicy(t *testing.T) {
	newRequest := func() *http.Request {
		req := httptest.NewRequest(http.MethodGet, "/login", nil)
		req.RemoteAddr = "192.0.2.10:43210"
		return req
	}
	status := func(m *Manager, req *http.Request) int {
		rec := httptest.NewRecorder()
		m.LoginHandler(rec, req)
		return rec.Code
	}

	if got := status(newTestManager(t), newRequest()); got != http.StatusForbidden {
		t.Fatalf("plaintext remote login status = %d, want 403", got)
	}

	req := newRequest()
	req.RemoteAddr = "127.0.0.1:43210"
	if got := status(newTestManager(t), req); got != http.StatusOK {
		t.Fatalf("loopback login status = %d, want 200", got)
	}

	req = newRequest()
	req.TLS = &tls.ConnectionState{}
	if got := status(newTestManager(t), req); got != http.StatusOK {
		t.Fatalf("TLS login status = %d, want 200", got)
	}

	m, err := NewManager(Options{PasswordHash: testPasswordHash, TrustProxy: true})
	if err != nil {
		t.Fatal(err)
	}
	req = newRequest()
	req.Header.Set("X-Forwarded-Proto", "https")
	if got := status(m, req); got != http.StatusOK {
		t.Fatalf("trusted HTTPS proxy login status = %d, want 200", got)
	}
	req.Header.Set("X-Forwarded-Proto", "http")
	if got := status(m, req); got != http.StatusForbidden {
		t.Fatalf("trusted plaintext proxy login status = %d, want 403", got)
	}

	m, err = NewManager(Options{PasswordHash: testPasswordHash, AllowInsecureHTTP: true})
	if err != nil {
		t.Fatal(err)
	}
	if got := status(m, newRequest()); got != http.StatusOK {
		t.Fatalf("insecure override login status = %d, want 200", got)
	}
}

func TestAnonymousLoginFormUsesSeparateCookie(t *testing.T) {
	m := newTestManager(t)
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/login", nil)
	req.RemoteAddr = "127.0.0.1:43210"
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
	req.RemoteAddr = "127.0.0.1:43210"
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.AddCookie(&http.Cookie{Name: m.cookieName, Value: id})
	rec := httptest.NewRecorder()
	m.LoginHandler(rec, req)
	if location := rec.Header().Get("Location"); location != "/dashboard?tab=flows" {
		t.Fatalf("Location = %q, want form destination", location)
	}
}
