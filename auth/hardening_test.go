package auth

import (
	"context"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

const (
	testSecret = "jwt-secret-key-that-is-at-least-32-bytes"
	testAES    = "01234567890123456789012345678901"
)

func boundOpts() ManagerOptions {
	return ManagerOptions{SecretKey: testSecret, Issuer: "issuer", Audience: []string{"api"}}
}

// ---- 1: access tokens bound to a session ----

func TestManagerRevocationBySession(t *testing.T) {
	store, _ := sessionFixture(t)
	ctx := context.Background()
	session, err := store.Create(ctx, "user-1", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	opts := boundOpts()
	opts.Revocation, opts.RevocationBySession = store, true
	manager, err := NewManagerWithOptions(opts)
	if err != nil {
		t.Fatal(err)
	}
	token, err := manager.GenerateToken(UserInfo{ID: "user-1", SessionID: session.ID}, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.ValidateToken(token); err != nil {
		t.Fatalf("live session rejected: %v", err)
	}
	if err := store.Revoke(ctx, session.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := manager.ValidateToken(token); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("revoked session accepted: %v", err)
	}
	if _, err := manager.GenerateToken(UserInfo{ID: "user-1"}, time.Minute); !errors.Is(err, ErrInvalidIdentity) {
		t.Fatalf("token without session ID issued: %v", err)
	}
	opts.Revocation = nil
	if _, err := NewManagerWithOptions(opts); !errors.Is(err, ErrSessionBindingNeedsRevocation) {
		t.Fatalf("session binding without checker: %v", err)
	}
}

func TestEncryptedRevocationBySession(t *testing.T) {
	store, _ := sessionFixture(t)
	ctx := context.Background()
	session, _ := store.Create(ctx, "user-1", time.Hour)
	manager, err := NewEncryptedManagerWithOptions(EncryptedManagerOptions{
		SecretKey: testSecret, AESKey: testAES, Issuer: "issuer", Audience: []string{"api"},
		Revocation: store, RevocationBySession: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	token, err := manager.GenerateToken(UserInfo{ID: "user-1", SessionID: session.ID}, time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.ValidateToken(token, nil); err != nil {
		t.Fatal(err)
	}
	_ = store.Revoke(ctx, session.ID)
	if _, err := manager.ValidateToken(token, nil); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("revoked session accepted: %v", err)
	}
}

type sessionPayload struct{ User, Session string }

func TestGenericEncryptedRevocationBySession(t *testing.T) {
	store, _ := sessionFixture(t)
	ctx := context.Background()
	session, _ := store.Create(ctx, "u", time.Hour)
	opts := GenericEncryptedManagerOptions[sessionPayload]{
		EncryptedManagerOptions: EncryptedManagerOptions{
			SecretKey: testSecret, AESKey: testAES, Issuer: "issuer", Audience: []string{"api"},
			Revocation: store, RevocationBySession: true,
		},
		Subject: func(p sessionPayload) (string, error) { return p.User, nil },
	}
	if _, err := NewGenericEncryptedManagerWithOptions(opts); err == nil {
		t.Fatal("RevocationBySession accepted without a session extractor")
	}
	opts.SessionID = func(p sessionPayload) (string, error) { return p.Session, nil }
	manager, err := NewGenericEncryptedManagerWithOptions(opts)
	if err != nil {
		t.Fatal(err)
	}
	token, err := manager.GenerateTokenContext(ctx, sessionPayload{User: "u", Session: session.ID}, time.Minute, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := manager.ValidateTokenContext(ctx, token, nil); err != nil {
		t.Fatal(err)
	}
	_ = store.Revoke(ctx, session.ID)
	if _, err := manager.ValidateTokenContext(ctx, token, nil); !errors.Is(err, ErrTokenRevoked) {
		t.Fatalf("revoked session accepted: %v", err)
	}
}

// ---- 2: grace window ----

func TestRefreshGraceWindow(t *testing.T) {
	store, mr := sessionFixtureWith(t, func(o *SessionStoreOptions) { o.GracePeriod = 10 * time.Second })
	ctx := context.Background()
	base := time.Unix(1800000000, 0)
	mr.SetTime(base)
	first, err := store.Create(ctx, "user", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Rotate(ctx, first.ID, first.RefreshToken); err != nil {
		t.Fatal(err)
	}
	mr.SetTime(base.Add(5 * time.Second))
	retried, err := store.Rotate(ctx, first.ID, first.RefreshToken) // lost response / second tab
	if err != nil {
		t.Fatalf("retry inside grace logged the user out: %v", err)
	}
	if revoked, _ := store.IsRevoked(ctx, first.ID); revoked {
		t.Fatal("grace retry revoked the session")
	}
	if _, err := store.Rotate(ctx, first.ID, retried.RefreshToken); err != nil {
		t.Fatalf("chain broken after grace retry: %v", err)
	}
	mr.SetTime(base.Add(30 * time.Second))
	if _, err := store.Rotate(ctx, first.ID, first.RefreshToken); !errors.Is(err, ErrRefreshReplay) {
		t.Fatalf("replay after grace = %v", err)
	}
	if revoked, _ := store.IsRevoked(ctx, first.ID); !revoked {
		t.Fatal("replay after grace left the session active")
	}
}

// ---- 3: fixed-size replay history, unlimited rotations ----

func TestRotationHistoryIsBounded(t *testing.T) {
	store, mr := sessionFixtureWith(t, func(o *SessionStoreOptions) { o.MaxRotations, o.GracePeriod = 0, -1 })
	ctx := context.Background()
	session, err := store.Create(ctx, "user", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	key, _ := store.key(session.ID)
	tokens := []string{session.RefreshToken}
	fieldsAfter := func() int { f, _ := mr.HKeys(key); return len(f) }
	var early int
	for i := 1; i <= 30; i++ {
		session, err = store.Rotate(ctx, session.ID, session.RefreshToken)
		if err != nil {
			t.Fatalf("rotation %d: %v", i, err)
		}
		tokens = append(tokens, session.RefreshToken)
		if i == 3 {
			early = fieldsAfter()
		}
	}
	if late := fieldsAfter(); late != early {
		t.Fatalf("session hash grew with rotations: %d -> %d fields", early, late)
	}
	if _, err := store.Rotate(ctx, session.ID, tokens[0]); !errors.Is(err, ErrInvalidRefreshToken) {
		t.Fatalf("token older than the history = %v", err)
	}
	if revoked, _ := store.IsRevoked(ctx, session.ID); revoked {
		t.Fatal("forgotten token revoked a healthy session")
	}
	if _, err := store.Rotate(ctx, session.ID, tokens[len(tokens)-2]); !errors.Is(err, ErrRefreshReplay) {
		t.Fatalf("recent consumed token = %v", err)
	}
}

// ---- 4: per-subject revocation and limits ----

func TestRevokeSubjectAndListSessions(t *testing.T) {
	store, _ := sessionFixture(t)
	ctx := context.Background()
	var mine []*RefreshSession
	for range 3 {
		s, err := store.Create(ctx, "user", time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		mine = append(mine, s)
	}
	other, _ := store.Create(ctx, "other", time.Hour)
	if list, err := store.ListSessions(ctx, "user"); err != nil || len(list) != 3 {
		t.Fatalf("list=%v %v", list, err)
	}
	if err := store.RevokeSubject(ctx, "user"); err != nil {
		t.Fatal(err)
	}
	for _, s := range mine {
		if revoked, _ := store.IsRevoked(ctx, s.ID); !revoked {
			t.Fatalf("session %s survived RevokeSubject", s.ID)
		}
	}
	if revoked, _ := store.IsRevoked(ctx, other.ID); revoked {
		t.Fatal("RevokeSubject touched another subject")
	}
	if list, _ := store.ListSessions(ctx, "user"); len(list) != 0 {
		t.Fatalf("revoked sessions still listed: %v", list)
	}
	if err := store.RevokeSubject(ctx, ""); !errors.Is(err, ErrInvalidIdentity) {
		t.Fatal(err)
	}
}

func TestMaxSessionsPerSubjectEvictsSoonestToExpire(t *testing.T) {
	store, _ := sessionFixtureWith(t, func(o *SessionStoreOptions) { o.GracePeriod, o.MaxSessionsPerSubject = -1, 2 })
	ctx := context.Background()
	var ids []string
	for _, ttl := range []time.Duration{time.Hour, 2 * time.Hour, 3 * time.Hour} {
		s, err := store.Create(ctx, "user", ttl)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, s.ID)
	}
	for i, want := range []bool{true, false, false} {
		if revoked, _ := store.IsRevoked(ctx, ids[i]); revoked != want {
			t.Fatalf("session %d revoked=%v want %v", i, revoked, want)
		}
	}
}

// ---- 5: issuer and audience are mandatory ----

func TestIssuerAndAudienceAreRequired(t *testing.T) {
	build := map[string]func(ManagerOptions) error{
		"standard": func(o ManagerOptions) error { _, err := NewManagerWithOptions(o); return err },
		"encrypted": func(o ManagerOptions) error {
			_, err := NewEncryptedManagerWithOptions(EncryptedManagerOptions{SecretKey: o.SecretKey, AESKey: testAES, Issuer: o.Issuer, Audience: o.Audience, AllowUnboundTokens: o.AllowUnboundTokens})
			return err
		},
		"generic": func(o ManagerOptions) error {
			_, err := NewGenericManagerWithOptions(GenericManagerOptions[*CustomClaims]{SecretKey: o.SecretKey, Issuer: o.Issuer, Audience: o.Audience, AllowUnboundTokens: o.AllowUnboundTokens})
			return err
		},
	}
	for name, fn := range build {
		for label, opts := range map[string]ManagerOptions{
			"none":           {SecretKey: testSecret},
			"issuer only":    {SecretKey: testSecret, Issuer: "i"},
			"audience only":  {SecretKey: testSecret, Audience: []string{"a"}},
			"blank audience": {SecretKey: testSecret, Issuer: "i", Audience: []string{" "}},
		} {
			if err := fn(opts); !errors.Is(err, ErrIssuerAudienceRequired) {
				t.Errorf("%s/%s: err=%v", name, label, err)
			}
		}
		if err := fn(ManagerOptions{SecretKey: testSecret, AllowUnboundTokens: true}); err != nil {
			t.Errorf("%s: opt-out rejected: %v", name, err)
		}
		if err := fn(boundOpts()); err != nil {
			t.Errorf("%s: bound config rejected: %v", name, err)
		}
	}
}

// ---- 6: Redis failures are dependency failures, never credential failures ----

func TestSessionStoreReportsBackendOutage(t *testing.T) {
	store, mr := sessionFixture(t)
	ctx := context.Background()
	session, err := store.Create(ctx, "user", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	mr.Close()
	_, createErr := store.Create(ctx, "user", time.Hour)
	_, rotateErr := store.Rotate(ctx, session.ID, session.RefreshToken)
	revokeErr := store.Revoke(ctx, session.ID)
	for name, err := range map[string]error{"create": createErr, "rotate": rotateErr, "revoke": revokeErr} {
		if !errors.Is(err, ErrAuthBackendUnavailable) {
			t.Errorf("%s during outage = %v", name, err)
			continue
		}
		if status, _ := HTTPStatus(err); status != http.StatusServiceUnavailable {
			t.Errorf("%s status = %d", name, status)
		}
	}
	// A bad credential is still a 401, even with the backend down.
	if _, err := store.Rotate(ctx, "bad", session.RefreshToken); errors.Is(err, ErrAuthBackendUnavailable) {
		t.Fatalf("malformed ID reported as outage: %v", err)
	}
	if status, _ := HTTPStatus(ErrInvalidRefreshToken); status != http.StatusUnauthorized {
		t.Fatalf("credential status = %d", status)
	}
}

// ---- 7: reloadable keys ----

func TestReloadableKeyProvider(t *testing.T) {
	ctx := context.Background()
	v1, v2 := []byte(strings.Repeat("1", 32)), []byte(strings.Repeat("2", 32))
	active, failing := "v1", false
	load := func(context.Context) (string, map[string][]byte, error) {
		if failing {
			return "", nil, errors.New("vault down")
		}
		return active, map[string][]byte{"v1": v1, "v2": v2}, nil
	}
	now := time.Unix(1800000000, 0)
	provider, err := NewReloadableKeyProvider(ctx, load, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	provider.now = func() time.Time { return now }
	provider.loadedAt = now

	active = "v2"
	if key, _ := provider.CurrentKey(ctx); key.ID != "v1" {
		t.Fatalf("reloaded before TTL: %s", key.ID)
	}
	now = now.Add(2 * time.Minute)
	if key, _ := provider.CurrentKey(ctx); key.ID != "v2" {
		t.Fatalf("did not rotate after TTL: %s", key.ID)
	}
	failing = true
	now = now.Add(2 * time.Minute)
	if key, err := provider.CurrentKey(ctx); err != nil || key.ID != "v2" {
		t.Fatalf("outage dropped the last good keyring: %v %v", key.ID, err)
	}
	if _, err := NewReloadableKeyProvider(ctx, load, time.Minute); err == nil {
		t.Fatal("startup with a failing loader succeeded")
	}
}

// ---- 8: asymmetric algorithms ----

func pemPair(t *testing.T, alg string) (private, public []byte) {
	t.Helper()
	var priv any
	var pub any
	switch alg {
	case AlgRS256:
		k, err := rsa.GenerateKey(rand.Reader, 2048)
		if err != nil {
			t.Fatal(err)
		}
		priv, pub = k, &k.PublicKey
	case AlgES256:
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		priv, pub = k, &k.PublicKey
	default:
		p, k, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		priv, pub = k, p
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		t.Fatal(err)
	}
	pubDER, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der}), pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: pubDER})
}

func managerFor(t *testing.T, key []byte) *Manager {
	t.Helper()
	provider, err := NewStaticKeyProvider("k1", map[string][]byte{"k1": key})
	if err != nil {
		t.Fatal(err)
	}
	opts := boundOpts()
	opts.SecretKey, opts.SigningKeys = "", provider
	manager, err := NewManagerWithOptions(opts)
	if err != nil {
		t.Fatal(err)
	}
	return manager
}

func TestAsymmetricSigning(t *testing.T) {
	for _, alg := range []string{AlgRS256, AlgES256, AlgEdDSA} {
		t.Run(alg, func(t *testing.T) {
			private, public := pemPair(t, alg)
			issuer, verifier := managerFor(t, private), managerFor(t, public)
			token, err := issuer.GenerateToken(UserInfo{ID: "u"}, time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			if parsed, _, _ := jwt.NewParser().ParseUnverified(token, &CustomClaims{}); parsed.Method.Alg() != alg {
				t.Fatalf("signed with %s", parsed.Method.Alg())
			}
			if _, err := verifier.ValidateToken(token); err != nil {
				t.Fatalf("public key rejected its token: %v", err)
			}
			if _, err := verifier.GenerateToken(UserInfo{ID: "u"}, time.Minute); !errors.Is(err, ErrInvalidKey) {
				t.Fatalf("verify-only service minted a token: %v", err)
			}
			_, otherPublic := pemPair(t, alg)
			if _, err := managerFor(t, otherPublic).ValidateToken(token); err == nil {
				t.Fatal("token verified under a different key")
			}
		})
	}
}

func TestAsymmetricKeysRejectAlgorithmConfusion(t *testing.T) {
	_, public := pemPair(t, AlgRS256)
	verifier := managerFor(t, public)
	now := time.Now()
	claims := CustomClaims{UserInfo: UserInfo{ID: "u"}, RegisteredClaims: jwt.RegisteredClaims{
		ExpiresAt: jwt.NewNumericDate(now.Add(time.Hour)), IssuedAt: jwt.NewNumericDate(now), NotBefore: jwt.NewNumericDate(now),
		Issuer: "issuer", Audience: jwt.ClaimStrings{"api"}, Subject: "u", ID: "jti",
	}}
	// Classic attack: HMAC-sign with the public key bytes as the secret.
	forged := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	forged.Header["kid"] = "k1"
	token, err := forged.SignedString(public)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.ValidateToken(token); err == nil {
		t.Fatal("HS256 token forged with the public key was accepted")
	}
	// An RSA token naming an HMAC key must not verify either.
	private, _ := pemPair(t, AlgRS256)
	rs := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	rs.Header["kid"] = "k1"
	key, _ := parsePEMKey(private)
	rsToken, _ := rs.SignedString(key.private)
	if _, err := managerFor(t, []byte(testSecret)).ValidateToken(rsToken); err == nil {
		t.Fatal("RS256 token verified against an HMAC key")
	}
}

func TestWeakOrUnsupportedPEMKeysAreRejected(t *testing.T) {
	small, _ := rsa.GenerateKey(rand.Reader, 1024)
	der, _ := x509.MarshalPKCS8PrivateKey(small)
	weak := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	if _, err := NewStaticKeyProvider("k", map[string][]byte{"k": weak}); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("1024-bit RSA accepted: %v", err)
	}
	garbage := []byte("-----BEGIN PRIVATE KEY-----\nAAAA\n-----END PRIVATE KEY-----\n" + strings.Repeat("x", 40))
	if _, err := NewStaticKeyProvider("k", map[string][]byte{"k": garbage}); !errors.Is(err, ErrInvalidKey) {
		t.Fatalf("garbage PEM accepted: %v", err)
	}
}

// ---- 11: AES-GCM usage limit ----

func TestEncryptionKeyUsageLimit(t *testing.T) {
	manager, err := NewEncryptedManagerWithOptions(EncryptedManagerOptions{SecretKey: testSecret, AESKey: testAES, Issuer: "i", Audience: []string{"a"}})
	if err != nil {
		t.Fatal(err)
	}
	manager.aead.limit = 2
	for range 2 {
		if _, err := manager.GenerateToken(UserInfo{ID: "u"}, time.Minute, nil); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := manager.GenerateToken(UserInfo{ID: "u"}, time.Minute, nil); !errors.Is(err, ErrKeyUsageExceeded) {
		t.Fatalf("key used past its limit: %v", err)
	}
}

// ---- 13: nil receivers on the Redis revocation helpers ----

func TestGenericManagerNilReceiverRevocation(t *testing.T) {
	var m *genericManager[*CustomClaims]
	if err := m.RevokeToken(context.Background(), "id", time.Minute); !errors.Is(err, ErrInvalidManager) {
		t.Fatal(err)
	}
	if _, err := m.IsRevoked(context.Background(), "id"); !errors.Is(err, ErrInvalidManager) {
		t.Fatal(err)
	}
}
