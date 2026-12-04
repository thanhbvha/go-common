package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/thanhbvha/go-common/v2/auth"
)

const testSecret = "jwt-secret-key-that-is-at-least-32-bytes"

// call sends one request and returns the status and decoded JSON body.
func call(t *testing.T, h http.Handler, method, path, token string, body any, cookies ...*http.Cookie) (int, map[string]any, http.Header) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		reader = strings.NewReader(string(raw))
	}
	req := httptest.NewRequest(method, path, reader)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for _, c := range cookies {
		req.AddCookie(c)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	var decoded map[string]any
	_ = json.Unmarshal(rec.Body.Bytes(), &decoded)
	return rec.Code, decoded, rec.Result().Header
}

func str(m map[string]any, key string) string {
	v, _ := m[key].(string)
	return v
}

func expect(t *testing.T, label string, got, want int) {
	t.Helper()
	if got != want {
		t.Fatalf("%s: status=%d want %d", label, got, want)
	}
}

// ---- standard demo: the same routes on every stack ----

// fiberHandler adapts a Fiber app to http.Handler for the shared test.
type fiberHandler struct {
	t   *testing.T
	app interface {
		Test(*http.Request, ...int) (*http.Response, error)
	}
}

func (f fiberHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	resp, err := f.app.Test(r, -1)
	if err != nil {
		f.t.Fatal(err)
	}
	defer resp.Body.Close()
	for k, v := range resp.Header {
		w.Header()[k] = v
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = io.Copy(w, resp.Body)
}

func TestStandardDemoOnEveryStack(t *testing.T) {
	manager, err := newStandardManager(testSecret)
	if err != nil {
		t.Fatal(err)
	}
	stacks := map[string]http.Handler{
		"nethttp": newNetHTTPHandler(manager),
		"fiber":   fiberHandler{t: t, app: newFiberApp(manager)},
		"gin":     newGinRouter(manager),
		"echo":    newEchoApp(manager),
	}
	for name, h := range stacks {
		t.Run(name, func(t *testing.T) {
			status, login, _ := call(t, h, "POST", "/login?user=alice", "", nil)
			expect(t, "alice login", status, 200)
			alice := str(login, "access_token")
			status, login, _ = call(t, h, "POST", "/login?user=bob", "", nil)
			expect(t, "bob login", status, 200)
			bob := str(login, "access_token")
			status, _, _ = call(t, h, "POST", "/login?user=mallory", "", nil)
			expect(t, "unknown user", status, 401)

			expect(t, "profile without token", first(call(t, h, "GET", "/api/profile", "", nil)), 401)
			expect(t, "profile as bob", first(call(t, h, "GET", "/api/profile", bob, nil)), 200)
			expect(t, "admin without token", first(call(t, h, "GET", "/api/admin", "", nil)), 401)
			expect(t, "admin as bob", first(call(t, h, "GET", "/api/admin", bob, nil)), 403)
			status, body, _ := call(t, h, "GET", "/api/admin", alice, nil)
			expect(t, "admin as alice", status, 200)
			if user, _ := body["user"].(map[string]any); str(user, "role") != "admin" {
				t.Fatalf("body=%v", body)
			}
			expect(t, "tampered token", first(call(t, h, "GET", "/api/profile", alice+"x", nil)), 401)
		})
	}
}

func first(status int, _ map[string]any, _ http.Header) int { return status }

// A 401 carries the RFC 6750 challenge; a 403 does not (the caller is known).
func TestStandardDemoChallenges(t *testing.T) {
	manager, err := newStandardManager(testSecret)
	if err != nil {
		t.Fatal(err)
	}
	h := newNetHTTPHandler(manager)
	_, _, header := call(t, h, "GET", "/api/profile", "", nil)
	if got := header.Get("WWW-Authenticate"); got != "Bearer" {
		t.Fatalf("missing token challenge=%q", got)
	}
	_, login, _ := call(t, h, "POST", "/login?user=bob", "", nil)
	status, _, header := call(t, h, "GET", "/api/admin", str(login, "access_token"), nil)
	if status != 403 || header.Get("WWW-Authenticate") != "" {
		t.Fatalf("forbidden status=%d challenge=%q", status, header.Get("WWW-Authenticate"))
	}
}

// A token minted for another audience must not work, which is why Issuer and
// Audience are mandatory.
func TestStandardDemoRejectsTokenForOtherAudience(t *testing.T) {
	other, err := auth.NewManagerWithOptions(auth.ManagerOptions{SecretKey: testSecret, Issuer: exampleIssuer, Audience: []string{"some-other-api"}})
	if err != nil {
		t.Fatal(err)
	}
	token, err := other.GenerateToken(demoUsers["alice"], time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	manager, _ := newStandardManager(testSecret)
	expect(t, "wrong audience", first(call(t, newNetHTTPHandler(manager), "GET", "/api/profile", token, nil)), 401)
}

// ---- encrypted demo ----

func TestEncryptedDemoBindsTokenToCookie(t *testing.T) {
	manager, err := auth.NewEncryptedManagerWithOptions(auth.EncryptedManagerOptions{
		SecretKey: testSecret, AESKey: "01234567890123456789012345678901",
		Issuer: exampleIssuer, Audience: []string{exampleAudience}, AADPolicy: auth.RequireAAD,
	})
	if err != nil {
		t.Fatal(err)
	}
	h := newEncryptedHandler(manager)
	login := func(user string) (string, *http.Cookie) {
		req := httptest.NewRequest("POST", "/login?user="+user, nil)
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		expect(t, user+" login", rec.Code, 200)
		var body map[string]any
		_ = json.Unmarshal(rec.Body.Bytes(), &body)
		cookies := rec.Result().Cookies()
		if len(cookies) != 1 || !cookies[0].HttpOnly || cookies[0].SameSite != http.SameSiteStrictMode {
			t.Fatalf("session cookie=%v", cookies)
		}
		return str(body, "access_token"), cookies[0]
	}
	aliceToken, aliceCookie := login("alice")
	_, otherCookie := login("alice")

	expect(t, "token + its cookie", first(call(t, h, "GET", "/api/profile", aliceToken, nil, aliceCookie)), 200)
	expect(t, "token without cookie", first(call(t, h, "GET", "/api/profile", aliceToken, nil)), 401)
	expect(t, "token with another session's cookie", first(call(t, h, "GET", "/api/profile", aliceToken, nil, otherCookie)), 401)
	expect(t, "admin as alice", first(call(t, h, "GET", "/api/admin", aliceToken, nil, aliceCookie)), 200)
	bobToken, bobCookie := login("bob")
	expect(t, "admin as bob", first(call(t, h, "GET", "/api/admin", bobToken, nil, bobCookie)), 403)
}

// ---- Redis-backed demos (miniredis) ----

func redisFixture(t *testing.T) *redis.Client {
	t.Helper()
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func TestGenericDemoSessionLifecycle(t *testing.T) {
	client := redisFixture(t)
	sessions, err := auth.NewRedisSessionStore(auth.SessionStoreOptions{Redis: client, Namespace: "test:generic"})
	if err != nil {
		t.Fatal(err)
	}
	manager, err := newGenericManager(testSecret, sessions)
	if err != nil {
		t.Fatal(err)
	}
	limit, err := authRateLimit(client, 100)
	if err != nil {
		t.Fatal(err)
	}
	h, err := newGenericHandler(sessions, manager, limit)
	if err != nil {
		t.Fatal(err)
	}

	status, login, header := call(t, h, "POST", "/login?user=alice", "", nil)
	expect(t, "login", status, 200)
	if header.Get("Cache-Control") != "no-store" {
		t.Fatalf("token response is cacheable: %q", header.Get("Cache-Control"))
	}
	access, refresh, sid := str(login, "access_token"), str(login, "refresh_token"), str(login, "session_id")
	expect(t, "profile", first(call(t, h, "GET", "/api/profile", access, nil)), 200)
	expect(t, "admin via custom-claims policy", first(call(t, h, "GET", "/api/admin", access, nil)), 200)

	_, bobLogin, _ := call(t, h, "POST", "/login?user=bob", "", nil)
	expect(t, "admin as bob", first(call(t, h, "GET", "/api/admin", str(bobLogin, "access_token"), nil)), 403)

	status, rotated, _ := call(t, h, "POST", "/refresh", "", map[string]string{"session_id": sid, "refresh_token": refresh})
	expect(t, "refresh", status, 200)
	if str(rotated, "refresh_token") == refresh {
		t.Fatal("refresh token was not rotated")
	}
	expect(t, "malformed refresh", first(call(t, h, "POST", "/refresh", "", map[string]string{"session_id": "x"})), 400)
	expect(t, "refresh with a made-up token", first(call(t, h, "POST", "/refresh", "", map[string]string{"session_id": sid, "refresh_token": strings.Repeat("0", 64)})), 401)

	expect(t, "logout", first(call(t, h, "POST", "/logout", access, nil)), 204)
	expect(t, "token after logout", first(call(t, h, "GET", "/api/profile", access, nil)), 401)
}

func TestGenericDemoReportsRedisOutageAs503(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer client.Close()
	sessions, _ := auth.NewRedisSessionStore(auth.SessionStoreOptions{Redis: client, Namespace: "test:outage"})
	manager, _ := newGenericManager(testSecret, sessions)
	limit, _ := authRateLimit(client, 100)
	h, _ := newGenericHandler(sessions, manager, limit)
	_, login, _ := call(t, h, "POST", "/login", "", nil)
	access, refresh, sid := str(login, "access_token"), str(login, "refresh_token"), str(login, "session_id")

	mr.Close()
	// The rate limiter fails closed too, so login/refresh answer 429/503, never 200.
	for _, path := range []string{"/login", "/refresh"} {
		status, _, _ := call(t, h, "POST", path, "", map[string]string{"session_id": sid, "refresh_token": refresh})
		if status == 200 || status == 401 {
			t.Fatalf("%s during outage answered %d", path, status)
		}
	}
	// A valid token cannot be proven live without Redis: 503, not 401, so the
	// client keeps its credentials and retries.
	expect(t, "profile during outage", first(call(t, h, "GET", "/api/profile", access, nil)), 503)
}

func TestSessionsDemoLifecycle(t *testing.T) {
	client := redisFixture(t)
	sessions, err := auth.NewRedisSessionStore(auth.SessionStoreOptions{Redis: client, Namespace: "test:sessions", MaxSessionsPerSubject: maxSessionsPerUser})
	if err != nil {
		t.Fatal(err)
	}
	manager, err := newSessionManager(testSecret, sessions)
	if err != nil {
		t.Fatal(err)
	}
	limit, _ := authRateLimit(client, 1000)
	h, err := newSessionsHandler(sessions, manager, limit)
	if err != nil {
		t.Fatal(err)
	}
	login := func(user string) map[string]any {
		status, body, _ := call(t, h, "POST", "/login?user="+user, "", nil)
		expect(t, user+" login", status, 200)
		return body
	}

	one := login("alice")
	access, refresh, sid := str(one, "access_token"), str(one, "refresh_token"), str(one, "session_id")
	status, profile, _ := call(t, h, "GET", "/api/profile", access, nil)
	expect(t, "profile", status, 200)
	if user, _ := profile["user"].(map[string]any); str(user, "sid") != sid {
		t.Fatalf("access token not bound to its session: %v", profile)
	}

	// A refresh whose response was lost is retried inside the grace window
	// instead of logging the user out.
	body := map[string]string{"session_id": sid, "refresh_token": refresh}
	expect(t, "refresh", first(call(t, h, "POST", "/refresh", "", body)), 200)
	expect(t, "retried refresh inside the grace window", first(call(t, h, "POST", "/refresh", "", body)), 200)
	expect(t, "session still alive", first(call(t, h, "GET", "/api/profile", access, nil)), 200)

	// Fill the per-user limit: the fourth sign-in ends the session that expires first.
	login("alice")
	login("alice")
	login("alice")
	expect(t, "oldest session evicted", first(call(t, h, "GET", "/api/profile", access, nil)), 401)

	three := login("alice")
	status, list, _ := call(t, h, "GET", "/api/sessions", str(three, "access_token"), nil)
	expect(t, "list sessions", status, 200)
	if got, _ := list["sessions"].([]any); len(got) != maxSessionsPerUser {
		t.Fatalf("sessions=%v", list)
	}

	bob := login("bob")
	expect(t, "logout-all", first(call(t, h, "POST", "/logout-all", str(three, "access_token"), nil)), 204)
	expect(t, "alice token after logout-all", first(call(t, h, "GET", "/api/profile", str(three, "access_token"), nil)), 401)
	expect(t, "bob unaffected", first(call(t, h, "GET", "/api/profile", str(bob, "access_token"), nil)), 200)
	expect(t, "logout", first(call(t, h, "POST", "/logout", str(bob, "access_token"), nil)), 204)
	expect(t, "bob after logout", first(call(t, h, "GET", "/api/profile", str(bob, "access_token"), nil)), 401)
}

// ---- jwks demo ----

func TestJWKSDemoVerifiesWithoutHoldingASecret(t *testing.T) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	identity, err := newIdentityService(jwksKeyID, key)
	if err != nil {
		t.Fatal(err)
	}
	idp := httptest.NewTLSServer(identity.handler())
	defer idp.Close()
	api, verifier, err := newVerifyingAPI(context.Background(), idp.URL+"/.well-known/jwks.json", auth.JWKSOptions{HTTPClient: idp.Client()})
	if err != nil {
		t.Fatal(err)
	}

	issue := func(user string) string {
		status, body, _ := call(t, identity.handler(), "POST", "/login?user="+user, "", nil)
		expect(t, user+" login", status, 200)
		return str(body, "access_token")
	}
	alice, bob := issue("alice"), issue("bob")
	expect(t, "alice profile", first(call(t, api, "GET", "/api/profile", alice, nil)), 200)
	expect(t, "alice admin", first(call(t, api, "GET", "/api/admin", alice, nil)), 200)
	expect(t, "bob admin", first(call(t, api, "GET", "/api/admin", bob, nil)), 403)
	expect(t, "tampered", first(call(t, api, "GET", "/api/profile", alice+"x", nil)), 401)

	// The API service holds only the public key: it cannot mint tokens.
	if _, err := verifier.GenerateToken(demoUsers["alice"], time.Hour); err == nil {
		t.Fatal("verification-only API issued a token")
	}
	// A token signed by an attacker's key, with the same kid, does not verify.
	attackerKey, _ := rsa.GenerateKey(rand.Reader, 2048)
	attacker, err := newIdentityService(jwksKeyID, attackerKey)
	if err != nil {
		t.Fatal(err)
	}
	_, forged, _ := call(t, attacker.handler(), "POST", "/login?user=alice", "", nil)
	expect(t, "forged token", first(call(t, api, "GET", "/api/admin", str(forged, "access_token"), nil)), 401)

	// The JWKS URL is validated: plain http is refused.
	if _, _, err := newVerifyingAPI(context.Background(), "http://idp.example/jwks.json", auth.JWKSOptions{}); err == nil {
		t.Fatal("plain http JWKS URL accepted")
	}
}

func TestDemoUserLookups(t *testing.T) {
	if user, ok := demoUser(""); !ok || user.Role != "admin" {
		t.Fatalf("default user=%v %v", user, ok)
	}
	if _, ok := demoUser("mallory"); ok {
		t.Fatal("unknown user resolved")
	}
	if user, ok := demoUserByID("user-bob"); !ok || user.Role != "user" {
		t.Fatalf("by id=%v %v", user, ok)
	}
	if _, ok := demoUserByID("nobody"); ok {
		t.Fatal("unknown id resolved")
	}
}
