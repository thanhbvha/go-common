package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func b64(b []byte) string { return base64.RawURLEncoding.EncodeToString(b) }

func rsaJWK(kid string, k *rsa.PublicKey) map[string]any {
	return map[string]any{"kty": "RSA", "kid": kid, "use": "sig", "alg": "RS256", "n": b64(k.N.Bytes()), "e": b64(big.NewInt(int64(k.E)).Bytes())}
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type jwksFixture struct {
	provider *JWKSKeyProvider
	keys     *atomic.Value
	hits     *atomic.Int32
	status   *atomic.Int32
	now      *time.Time
}

// newJWKSFixture serves f.keys over TLS, counts requests and runs the provider
// on a fake clock so TTL, cooldown and staleness are deterministic.
func newJWKSFixture(t *testing.T, initial []map[string]any) *jwksFixture {
	t.Helper()
	f := &jwksFixture{keys: &atomic.Value{}, hits: &atomic.Int32{}, status: &atomic.Int32{}}
	f.keys.Store(initial)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		f.hits.Add(1)
		if code := int(f.status.Load()); code != 0 {
			w.WriteHeader(code)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": f.keys.Load()})
	}))
	t.Cleanup(server.Close)
	start := time.Unix(1800000000, 0)
	f.now = &start
	provider, err := newJWKSKeyProvider(context.Background(), JWKSOptions{
		URL: server.URL, HTTPClient: server.Client(),
		TTL: time.Minute, MinRefreshInterval: 10 * time.Second, MaxStale: time.Hour,
	}, func() time.Time { return *f.now })
	if err != nil {
		t.Fatal(err)
	}
	f.provider = provider
	return f
}

func TestJWKSProviderParsesAllKeyTypes(t *testing.T) {
	rsaKey, _ := rsa.GenerateKey(rand.Reader, 2048)
	ecKey, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	edPub, _, _ := ed25519.GenerateKey(rand.Reader)
	ecBytes, _ := ecKey.PublicKey.Bytes()
	f := newJWKSFixture(t, []map[string]any{
		rsaJWK("rsa", &rsaKey.PublicKey),
		{"kty": "EC", "kid": "ec", "crv": "P-256", "x": b64(ecBytes[1:33]), "y": b64(ecBytes[33:])},
		{"kty": "OKP", "kid": "ed", "crv": "Ed25519", "x": b64(edPub)},
	})
	want := map[string]string{"rsa": AlgRS256, "ec": AlgES256, "ed": AlgEdDSA}
	for kid, alg := range want {
		pemKey, err := f.provider.Key(context.Background(), kid)
		if err != nil {
			t.Fatalf("%s: %v", kid, err)
		}
		if got, err := inferAlgorithm(pemKey); err != nil || got != alg {
			t.Fatalf("%s: alg=%q err=%v want %s", kid, got, err, alg)
		}
	}
}

// A service that holds only the JWKS verifies a token signed by someone else.
func TestJWKSBackedManagerVerifiesButCannotIssue(t *testing.T) {
	private, _ := pemPair(t, AlgRS256)
	token, err := managerFor(t, private).GenerateToken(UserInfo{ID: "u"}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	signer, _ := parsePEMKey(private)
	f := newJWKSFixture(t, []map[string]any{rsaJWK("k1", signer.public.(*rsa.PublicKey))})
	opts := boundOpts()
	opts.SecretKey, opts.SigningKeys = "", f.provider
	verifier, err := NewManagerWithOptions(opts)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.ValidateToken(token); err != nil {
		t.Fatalf("JWKS-backed manager rejected a valid token: %v", err)
	}
	if _, err := verifier.GenerateToken(UserInfo{ID: "u"}, time.Minute); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("JWKS-backed manager issued a token: %v", err)
	}
}

func TestJWKSRefreshOnUnknownKidIsRateLimited(t *testing.T) {
	k1, _ := rsa.GenerateKey(rand.Reader, 2048)
	k2, _ := rsa.GenerateKey(rand.Reader, 2048)
	f := newJWKSFixture(t, []map[string]any{rsaJWK("old", &k1.PublicKey)})
	ctx := context.Background()
	base := f.hits.Load() // the startup fetch

	// Forged kids must not turn into one fetch per request.
	*f.now = f.now.Add(11 * time.Second)
	for i := range 50 {
		if _, err := f.provider.Key(ctx, "forged-"+string(rune('a'+i%26))); !errors.Is(err, ErrKeyNotFound) {
			t.Fatalf("forged kid: %v", err)
		}
	}
	if got := f.hits.Load() - base; got != 1 {
		t.Fatalf("50 unknown kids caused %d fetches, want 1", got)
	}

	// A newly published key is picked up once the cooldown has passed.
	f.keys.Store([]map[string]any{rsaJWK("old", &k1.PublicKey), rsaJWK("new", &k2.PublicKey)})
	if _, err := f.provider.Key(ctx, "new"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("key visible inside the cooldown: %v", err)
	}
	*f.now = f.now.Add(11 * time.Second)
	if _, err := f.provider.Key(ctx, "new"); err != nil {
		t.Fatalf("rotated key not picked up: %v", err)
	}
	before := f.hits.Load()
	for range 20 {
		if _, err := f.provider.Key(ctx, "old"); err != nil {
			t.Fatal(err)
		}
	}
	if f.hits.Load() != before {
		t.Fatal("cached key caused a fetch")
	}
}

func TestJWKSOutageServesStaleThenFailsClosed(t *testing.T) {
	k, _ := rsa.GenerateKey(rand.Reader, 2048)
	f := newJWKSFixture(t, []map[string]any{rsaJWK("k", &k.PublicKey)})
	ctx := context.Background()
	f.status.Store(500)

	*f.now = f.now.Add(5 * time.Minute) // past TTL, inside MaxStale
	if _, err := f.provider.Key(ctx, "k"); err != nil {
		t.Fatalf("outage dropped a known key: %v", err)
	}
	*f.now = f.now.Add(2 * time.Hour) // past MaxStale
	_, err := f.provider.Key(ctx, "k")
	if !errors.Is(err, ErrAuthBackendUnavailable) {
		t.Fatalf("stale key set still trusted: %v", err)
	}
	if status, _ := HTTPStatus(err); status != http.StatusServiceUnavailable {
		t.Fatalf("status=%d", status)
	}
	f.status.Store(0)
	*f.now = f.now.Add(time.Minute)
	if _, err := f.provider.Key(ctx, "k"); err != nil {
		t.Fatalf("did not recover: %v", err)
	}
}

func TestJWKSWithdrawnKeyIsRejectedAfterRefresh(t *testing.T) {
	k1, _ := rsa.GenerateKey(rand.Reader, 2048)
	k2, _ := rsa.GenerateKey(rand.Reader, 2048)
	f := newJWKSFixture(t, []map[string]any{rsaJWK("a", &k1.PublicKey), rsaJWK("b", &k2.PublicKey)})
	f.keys.Store([]map[string]any{rsaJWK("b", &k2.PublicKey)})
	*f.now = f.now.Add(2 * time.Minute)
	if _, err := f.provider.Key(context.Background(), "a"); !errors.Is(err, ErrKeyNotFound) {
		t.Fatalf("withdrawn key still accepted: %v", err)
	}
}

func TestJWKSIgnoresUnusableKeysAndRejectsBadSets(t *testing.T) {
	good, _ := rsa.GenerateKey(rand.Reader, 2048)
	weak, _ := rsa.GenerateKey(rand.Reader, 1024)
	enc := rsaJWK("enc", &good.PublicKey)
	enc["use"] = "enc"
	wrongAlg := rsaJWK("wrongalg", &good.PublicKey)
	wrongAlg["alg"] = "ES256"
	hmac := map[string]any{"kty": "oct", "kid": "hmac", "k": "c2VjcmV0"}
	p384 := map[string]any{"kty": "EC", "kid": "p384", "crv": "P-384", "x": "AA", "y": "AA"}
	keys, err := parseJWKS(mustJSON(t, map[string]any{"keys": []map[string]any{
		rsaJWK("good", &good.PublicKey), rsaJWK("weak", &weak.PublicKey), enc, wrongAlg, hmac, rsaJWK("", &good.PublicKey), p384,
	}}))
	if err != nil || len(keys) != 1 || keys["good"] == nil {
		t.Fatalf("keys=%v err=%v", keys, err)
	}
	badExponent := map[string]any{"kty": "RSA", "kid": "e", "n": b64(good.N.Bytes()), "e": "AA"}
	for name, body := range map[string][]byte{
		"duplicate kid": mustJSON(t, map[string]any{"keys": []map[string]any{rsaJWK("x", &good.PublicKey), rsaJWK("x", &good.PublicKey)}}),
		"empty":         []byte(`{"keys":[]}`),
		"only unusable": mustJSON(t, map[string]any{"keys": []map[string]any{hmac}}),
		"bad exponent":  mustJSON(t, map[string]any{"keys": []map[string]any{badExponent}}),
		"not json":      []byte(`<html>`),
		"too many":      mustJSON(t, map[string]any{"keys": make([]map[string]any, maxJWKSKeys+1)}),
	} {
		if _, err := parseJWKS(body); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func TestJWKSURLPolicy(t *testing.T) {
	ctx := context.Background()
	for _, u := range []string{"", "not a url", "/relative", "http://idp.example/jwks", "https://user:pw@idp.example/jwks", "https://idp.example/jwks#frag", "ftp://idp.example/jwks"} {
		if _, err := NewJWKSKeyProvider(ctx, JWKSOptions{URL: u}); err == nil {
			t.Errorf("accepted %q", u)
		}
	}
	if _, err := NewJWKSKeyProvider(ctx, JWKSOptions{URL: "https://idp.example/jwks", TTL: time.Hour, MaxStale: time.Minute}); err == nil {
		t.Error("MaxStale shorter than TTL accepted")
	}
}

func TestJWKSDoesNotFollowRedirects(t *testing.T) {
	var hit atomic.Int32
	target := httptest.NewTLSServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hit.Add(1) }))
	defer target.Close()
	redirector := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusFound)
	}))
	defer redirector.Close()
	if _, err := NewJWKSKeyProvider(context.Background(), JWKSOptions{URL: redirector.URL, HTTPClient: redirector.Client()}); err == nil {
		t.Fatal("redirecting endpoint accepted")
	}
	if hit.Load() != 0 {
		t.Fatal("redirect was followed")
	}
}

func TestJWKSRejectsOversizedAndFailingEndpoints(t *testing.T) {
	large := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"keys":[],"pad":"` + strings.Repeat("x", maxJWKSBytes) + `"}`))
	}))
	defer large.Close()
	if _, err := NewJWKSKeyProvider(context.Background(), JWKSOptions{URL: large.URL, HTTPClient: large.Client()}); err == nil {
		t.Fatal("oversized response accepted")
	}
	down := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(503) }))
	defer down.Close()
	if _, err := NewJWKSKeyProvider(context.Background(), JWKSOptions{URL: down.URL, HTTPClient: down.Client()}); err == nil {
		t.Fatal("startup with a failing endpoint succeeded")
	}
}
