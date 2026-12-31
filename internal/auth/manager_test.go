package auth

import (
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
	"testing"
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
