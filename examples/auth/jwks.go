package main

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/thanhbvha/go-common/v2/auth"
	nethttpauth "github.com/thanhbvha/go-common/v2/auth/middleware/nethttp"
)

// The jwks demo shows asymmetric signing across two services, in one process:
//
//	identity service  holds the RS256 PRIVATE key, issues tokens and publishes the
//	                  matching public key at /.well-known/jwks.json
//	API service       holds no secret at all. It fetches the JWKS, verifies tokens
//	                  with it, and could not forge one even if it were compromised.
//
// In production these are separate deployments and the JWKS URL is an https
// address from configuration (your identity service or a third-party IdP).
// Never build the URL from a request or from a token's jku/x5u header.

const jwksKeyID = "2026-11"

// identityService issues tokens and publishes its public keys.
type identityService struct {
	manager *auth.Manager
	jwks    []byte
}

func newIdentityService(keyID string, key *rsa.PrivateKey) (*identityService, error) {
	der, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return nil, err
	}
	privatePEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	// A PEM private key makes the provider sign with RS256; no algorithm option.
	signing, err := auth.NewStaticKeyProvider(keyID, map[string][]byte{keyID: privatePEM})
	if err != nil {
		return nil, err
	}
	manager, err := auth.NewManagerWithOptions(auth.ManagerOptions{
		SigningKeys: signing,
		Issuer:      exampleIssuer,
		Audience:    []string{exampleAudience},
		MaxLifetime: time.Hour,
	})
	if err != nil {
		return nil, err
	}
	set, err := json.Marshal(map[string]any{"keys": []map[string]string{{
		"kty": "RSA", "use": "sig", "alg": "RS256", "kid": keyID,
		"n": base64.RawURLEncoding.EncodeToString(key.N.Bytes()),
		"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(key.E)).Bytes()),
	}}})
	if err != nil {
		return nil, err
	}
	return &identityService{manager: manager, jwks: set}, nil
}

func (s *identityService) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/jwks.json", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "public, max-age=300")
		_, _ = w.Write(s.jwks)
	})
	mux.HandleFunc("POST /login", func(w http.ResponseWriter, r *http.Request) {
		user, ok := demoUser(r.URL.Query().Get("user"))
		if !ok {
			http.Error(w, "Unknown demo user", http.StatusUnauthorized)
			return
		}
		token, err := s.manager.GenerateTokenContext(r.Context(), user, 15*time.Minute)
		if err != nil {
			http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
			return
		}
		setNoStore(w.Header())
		writeJSON(w, http.StatusOK, map[string]string{"access_token": token, "token_type": "Bearer"})
	})
	return mux
}

// newVerifyingAPI builds the resource server: a Manager over a JWKSKeyProvider.
// It can validate tokens but GenerateToken fails, because a JWKS has no private key.
func newVerifyingAPI(ctx context.Context, jwksURL string, opts auth.JWKSOptions) (http.Handler, *auth.Manager, error) {
	opts.URL = jwksURL
	keys, err := auth.NewJWKSKeyProvider(ctx, opts)
	if err != nil {
		return nil, nil, fmt.Errorf("load JWKS: %w", err)
	}
	manager, err := auth.NewManagerWithOptions(auth.ManagerOptions{
		SigningKeys: keys,
		Issuer:      exampleIssuer,
		Audience:    []string{exampleAudience},
		Leeway:      30 * time.Second,
		MaxLifetime: time.Hour,
	})
	if err != nil {
		return nil, nil, err
	}
	authenticate := nethttpauth.Middleware(manager)
	profile := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, ok := userFromContext(r.Context())
		if !ok {
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"user": user, "verified_with": "JWKS"})
	})
	mux := http.NewServeMux()
	mux.Handle("GET /api/profile", authenticate(profile))
	mux.Handle("GET /api/admin", authenticate(nethttpauth.RequireRole("admin")(profile)))
	return mux, manager, nil
}

func runJWKSDemo() error {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return err
	}
	identity, err := newIdentityService(jwksKeyID, key)
	if err != nil {
		return err
	}
	// TLS test server: the provider insists on https and never follows redirects.
	idp := httptest.NewTLSServer(identity.handler())
	defer idp.Close()
	api, _, err := newVerifyingAPI(context.Background(), idp.URL+"/.well-known/jwks.json", auth.JWKSOptions{
		HTTPClient: idp.Client(), // trusts the demo's self-signed certificate
		// TTL: 10m, MinRefreshInterval: 30s and MaxStale: 24h are the defaults.
	})
	if err != nil {
		return err
	}
	fmt.Printf("identity service (JWKS + login): %s\n", idp.URL)
	fmt.Println("try:  curl -k -X POST '" + idp.URL + "/login?user=alice'")
	runHTTPServer("JWKS-verifying API", &http.Server{Addr: address, Handler: api, ReadHeaderTimeout: 5 * time.Second})
	return nil
}
