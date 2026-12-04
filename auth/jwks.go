package auth

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultJWKSTTL      = 10 * time.Minute
	defaultJWKSCooldown = 30 * time.Second
	defaultJWKSMaxStale = 24 * time.Hour
	jwksFetchTimeout    = 5 * time.Second
	maxJWKSBytes        = 1 << 20
	maxJWKSKeys         = 100
)

// JWKSOptions configures a JWKSKeyProvider.
type JWKSOptions struct {
	// URL is the JWKS endpoint, for example https://idp.example/.well-known/jwks.json.
	// It must be https, carry no credentials, and come from configuration: never
	// from a request, a token claim (jku, x5u) or any other caller-supplied value.
	URL string
	// HTTPClient is optional (for a proxy or custom CA). Redirects are always
	// refused, whatever the client says.
	HTTPClient *http.Client
	// AllowInsecureHTTP permits an http:// URL. For local tests only.
	AllowInsecureHTTP bool
	// TTL is how long a fetched key set is trusted before the next request
	// reloads it. Zero uses 10 minutes.
	TTL time.Duration
	// MinRefreshInterval is the shortest gap between fetches, including the ones
	// an unknown kid triggers, so forged kids cannot make this service hammer the
	// endpoint. A key published right now may be rejected for up to this long.
	// Zero uses 30 seconds.
	MinRefreshInterval time.Duration
	// MaxStale is how long the last good key set keeps serving while the endpoint
	// is unreachable. After that, validation fails with ErrAuthBackendUnavailable
	// (HTTP 503), so a key withdrawn at the IdP cannot be trusted forever. Zero
	// uses 24 hours; it must not be shorter than TTL.
	MaxStale time.Duration
}

// JWKSKeyProvider verifies tokens with the public keys published at a JWKS URL.
// It is verification-only: CurrentKey fails, so a Manager built on it cannot
// issue tokens. Keys are cached and refreshed per JWKSOptions; a refresh never
// blocks requests whose key is already cached and fresh. RSA (2048 bits or more,
// RS256), P-256 (ES256) and Ed25519 (EdDSA) keys are used; other keys in the set
// are ignored, and so are keys whose "use" is not "sig" or whose "alg" differs
// from the algorithm the key supports.
//
// Tokens from a third-party IdP must still satisfy the manager's claim policy:
// exp, iat, nbf, sub and jti are required.
type JWKSKeyProvider struct {
	url      string
	client   *http.Client
	ttl      time.Duration
	cooldown time.Duration
	maxStale time.Duration
	now      func() time.Time

	snap atomic.Pointer[jwksSnapshot]

	mu          sync.Mutex // serializes fetches and guards lastAttempt
	lastAttempt time.Time
}

type jwksSnapshot struct {
	keys      map[string][]byte // kid -> PKIX public key PEM
	fetchedAt time.Time
}

// NewJWKSKeyProvider fetches the key set once, so a wrong URL or an unreachable
// endpoint fails at startup, and then keeps it fresh.
func NewJWKSKeyProvider(ctx context.Context, opts JWKSOptions) (*JWKSKeyProvider, error) {
	return newJWKSKeyProvider(ctx, opts, time.Now)
}

func newJWKSKeyProvider(ctx context.Context, opts JWKSOptions, now func() time.Time) (*JWKSKeyProvider, error) {
	parsed, err := url.Parse(opts.URL)
	if err != nil || parsed.Host == "" || parsed.User != nil || parsed.Fragment != "" {
		return nil, errors.New("auth: JWKS URL must be absolute, without credentials or fragment")
	}
	if parsed.Scheme != "https" && !(parsed.Scheme == "http" && opts.AllowInsecureHTTP) {
		return nil, errors.New("auth: JWKS URL must use https")
	}
	if opts.TTL < 0 || opts.MinRefreshInterval < 0 || opts.MaxStale < 0 {
		return nil, ErrInvalidDuration
	}
	p := &JWKSKeyProvider{
		url:      parsed.String(),
		ttl:      durationOr(opts.TTL, defaultJWKSTTL),
		cooldown: durationOr(opts.MinRefreshInterval, defaultJWKSCooldown),
		maxStale: durationOr(opts.MaxStale, defaultJWKSMaxStale),
		now:      now,
	}
	if p.maxStale < p.ttl {
		return nil, errors.New("auth: JWKS MaxStale must not be shorter than TTL")
	}
	client := &http.Client{}
	if opts.HTTPClient != nil {
		copied := *opts.HTTPClient
		client = &copied
	}
	client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	p.client = client

	keys, err := p.fetch(ctx)
	if err != nil {
		return nil, fmt.Errorf("auth: initial JWKS load: %w", err)
	}
	p.snap.Store(&jwksSnapshot{keys: keys, fetchedAt: now()})
	p.lastAttempt = now()
	return p, nil
}

func durationOr(value, fallback time.Duration) time.Duration {
	if value == 0 {
		return fallback
	}
	return value
}

// CurrentKey always fails: a JWKS holds public keys only.
func (p *JWKSKeyProvider) CurrentKey(context.Context) (KeyMaterial, error) {
	return KeyMaterial{}, fmt.Errorf("%w: JWKS provider is verification-only", ErrInvalidKey)
}

// Key returns the public key (PEM) published under keyID. An unknown keyID
// triggers at most one refresh per MinRefreshInterval.
func (p *JWKSKeyProvider) Key(ctx context.Context, keyID string) ([]byte, error) {
	if p == nil {
		return nil, ErrInvalidKey
	}
	if strings.TrimSpace(keyID) == "" {
		return nil, ErrInvalidKeyID
	}
	snap := p.snap.Load()
	if p.now().Sub(snap.fetchedAt) < p.ttl {
		if key, ok := snap.keys[keyID]; ok {
			return key, nil
		}
	}
	snap, fetchErr := p.refresh(ctx, snap)
	tooStale := p.now().Sub(snap.fetchedAt) > p.maxStale
	if key, ok := snap.keys[keyID]; ok && !tooStale {
		return key, nil
	}
	switch {
	case fetchErr != nil:
		return nil, fmt.Errorf("%w: JWKS refresh failed: %w", ErrAuthBackendUnavailable, fetchErr)
	case tooStale:
		return nil, fmt.Errorf("%w: JWKS is stale", ErrAuthBackendUnavailable)
	}
	return nil, fmt.Errorf("%w: %q", ErrKeyNotFound, keyID)
}

// refresh fetches unless another goroutine already did or the cooldown has not
// elapsed. It returns the snapshot to use, which is the old one if the fetch fails.
func (p *JWKSKeyProvider) refresh(ctx context.Context, seen *jwksSnapshot) (*jwksSnapshot, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if current := p.snap.Load(); current != seen {
		return current, nil
	}
	now := p.now()
	if now.Sub(p.lastAttempt) < p.cooldown {
		return seen, nil
	}
	p.lastAttempt = now
	// A client hanging up must not abort a refresh that every other request needs.
	keys, err := p.fetch(context.WithoutCancel(ctx))
	if err != nil {
		return seen, err
	}
	fresh := &jwksSnapshot{keys: keys, fetchedAt: p.now()}
	p.snap.Store(fresh)
	return fresh, nil
}

func (p *JWKSKeyProvider) fetch(ctx context.Context) (map[string][]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, jwksFetchTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	resp, err := p.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxJWKSBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxJWKSBytes {
		return nil, errors.New("JWKS response too large")
	}
	return parseJWKS(body)
}

type jwk struct {
	Kty string `json:"kty"`
	Kid string `json:"kid"`
	Use string `json:"use"`
	Alg string `json:"alg"`
	N   string `json:"n"`
	E   string `json:"e"`
	Crv string `json:"crv"`
	X   string `json:"x"`
	Y   string `json:"y"`
}

func parseJWKS(body []byte) (map[string][]byte, error) {
	var set struct {
		Keys []jwk `json:"keys"`
	}
	if err := json.Unmarshal(body, &set); err != nil {
		return nil, errors.New("invalid JWKS JSON")
	}
	if len(set.Keys) > maxJWKSKeys {
		return nil, errors.New("JWKS has too many keys")
	}
	keys := make(map[string][]byte, len(set.Keys))
	seen := make(map[string]bool, len(set.Keys))
	for _, k := range set.Keys {
		if k.Kid != "" {
			// An ambiguous kid could select a different key than the issuer meant.
			if seen[k.Kid] {
				return nil, fmt.Errorf("duplicate kid %q in JWKS", k.Kid)
			}
			seen[k.Kid] = true
		}
		if pemKey, ok := k.usable(); ok {
			keys[k.Kid] = pemKey
		}
	}
	if len(keys) == 0 {
		return nil, errors.New("JWKS contains no usable signing key")
	}
	return keys, nil
}

// usable converts the JWK to a PEM public key, or reports that this provider
// cannot use it.
func (k jwk) usable() ([]byte, bool) {
	if k.Kid == "" || (k.Use != "" && k.Use != "sig") {
		return nil, false
	}
	pub, err := k.publicKey()
	if err != nil {
		return nil, false
	}
	alg := algorithmOf(pub)
	if alg == "" || (k.Alg != "" && k.Alg != alg) {
		return nil, false
	}
	der, err := x509.MarshalPKIXPublicKey(pub)
	if err != nil {
		return nil, false
	}
	return pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der}), true
}

func (k jwk) publicKey() (crypto.PublicKey, error) {
	b64 := base64.RawURLEncoding
	switch k.Kty {
	case "RSA":
		n, err := b64.DecodeString(k.N)
		if err != nil {
			return nil, err
		}
		eBytes, err := b64.DecodeString(k.E)
		if err != nil {
			return nil, err
		}
		e := new(big.Int).SetBytes(eBytes)
		if !e.IsInt64() || e.Int64() < 3 || e.Int64() > 1<<31-1 || e.Bit(0) == 0 {
			return nil, errors.New("invalid RSA exponent")
		}
		return &rsa.PublicKey{N: new(big.Int).SetBytes(n), E: int(e.Int64())}, nil
	case "EC":
		if k.Crv != "P-256" {
			return nil, errors.New("unsupported curve")
		}
		x, errX := b64.DecodeString(k.X)
		y, errY := b64.DecodeString(k.Y)
		if errX != nil || errY != nil || len(x) != 32 || len(y) != 32 {
			return nil, errors.New("invalid EC coordinates")
		}
		return ecdsa.ParseUncompressedPublicKey(elliptic.P256(), append(append([]byte{4}, x...), y...))
	case "OKP":
		x, err := b64.DecodeString(k.X)
		if k.Crv != "Ed25519" || err != nil || len(x) != ed25519.PublicKeySize {
			return nil, errors.New("invalid Ed25519 key")
		}
		return ed25519.PublicKey(x), nil
	}
	return nil, errors.New("unsupported key type")
}
