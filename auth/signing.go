package auth

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"sync"

	"github.com/golang-jwt/jwt/v5"
)

// JWT algorithms accepted by Manager and GenericManager. A key's algorithm is
// fixed by its material: raw bytes are HMAC secrets (HS256) and PEM keys are
// RSA (RS256, at least 2048 bits), ECDSA P-256 (ES256) or Ed25519 (EdDSA). A
// token whose alg does not match the key it names is rejected, which prevents
// HMAC-with-public-key confusion. EncryptedManager accepts the same algorithms
// for its outer signature; its payload is always AES-GCM encrypted with a shared key.
const (
	AlgHS256 = "HS256"
	AlgRS256 = "RS256"
	AlgES256 = "ES256"
	AlgEdDSA = "EdDSA"
)

var signingAlgorithms = []string{AlgHS256, AlgRS256, AlgES256, AlgEdDSA}

func signingMethod(alg string) (jwt.SigningMethod, error) {
	switch alg {
	case "", AlgHS256:
		return jwt.SigningMethodHS256, nil
	case AlgRS256:
		return jwt.SigningMethodRS256, nil
	case AlgES256:
		return jwt.SigningMethodES256, nil
	case AlgEdDSA:
		return jwt.SigningMethodEdDSA, nil
	}
	return nil, ErrInvalidKey
}

type pemKey struct {
	private crypto.Signer // nil for a public-only key
	public  crypto.PublicKey
}

// Parsed keys are cached for the process lifetime by content digest, which
// suits keyrings; a provider that mints new keys per request grows the cache.
var pemKeys sync.Map

func isPEM(raw []byte) bool {
	return bytes.HasPrefix(bytes.TrimSpace(raw), []byte("-----BEGIN"))
}

// parsePEMKey accepts a PKIX public key or a PKCS#8/PKCS#1/SEC1 private key.
func parsePEMKey(raw []byte) (*pemKey, error) {
	digest := sha256.Sum256(raw)
	if cached, ok := pemKeys.Load(digest); ok {
		return cached.(*pemKey), nil
	}
	block, _ := pem.Decode(raw)
	if block == nil {
		return nil, ErrInvalidKey
	}
	var parsed *pemKey
	if pub, err := x509.ParsePKIXPublicKey(block.Bytes); err == nil {
		parsed = &pemKey{public: pub}
	} else if key, err := x509.ParsePKCS8PrivateKey(block.Bytes); err == nil {
		if signer, ok := key.(crypto.Signer); ok {
			parsed = &pemKey{private: signer, public: signer.Public()}
		}
	} else if key, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		parsed = &pemKey{private: key, public: key.Public()}
	} else if key, err := x509.ParseECPrivateKey(block.Bytes); err == nil {
		parsed = &pemKey{private: key, public: key.Public()}
	}
	if parsed == nil {
		return nil, ErrInvalidKey
	}
	actual, _ := pemKeys.LoadOrStore(digest, parsed)
	return actual.(*pemKey), nil
}

// algorithmOf returns the algorithm a public key may be used with, or "".
func algorithmOf(pub crypto.PublicKey) string {
	switch k := pub.(type) {
	case *rsa.PublicKey:
		if k.N.BitLen() >= 2048 {
			return AlgRS256
		}
	case *ecdsa.PublicKey:
		if k.Curve == elliptic.P256() {
			return AlgES256
		}
	case ed25519.PublicKey:
		return AlgEdDSA
	}
	return ""
}

// inferAlgorithm returns the algorithm implied by key material: "" (HS256) for
// raw bytes, otherwise the PEM key's algorithm.
func inferAlgorithm(raw []byte) (string, error) {
	if !isPEM(raw) {
		return "", nil
	}
	parsed, err := parsePEMKey(raw)
	if err != nil {
		return "", err
	}
	alg := algorithmOf(parsed.public)
	if alg == "" {
		return "", ErrInvalidKey
	}
	return alg, nil
}

// signToken signs claims with the key's algorithm and stamps its kid header.
func signToken(key KeyMaterial, claims jwt.Claims) (string, error) {
	method, err := signingMethod(key.Algorithm)
	if err != nil {
		return "", err
	}
	token := jwt.NewWithClaims(method, claims)
	token.Header["kid"] = key.ID
	var secret any = key.Value
	if method.Alg() == AlgHS256 {
		if isPEM(key.Value) {
			return "", ErrInvalidKey
		}
	} else {
		parsed, err := parsePEMKey(key.Value)
		if err != nil || parsed.private == nil || algorithmOf(parsed.public) != method.Alg() {
			return "", ErrInvalidKey
		}
		secret = parsed.private
	}
	signed, err := token.SignedString(secret)
	if err != nil {
		return "", fmt.Errorf("failed to sign token: %w", err)
	}
	return signed, nil
}

// verificationKeyfunc resolves the key named by the token's kid and checks that
// it belongs to the algorithm the token claims.
func verificationKeyfunc(ctx context.Context, provider KeyProvider) jwt.Keyfunc {
	return func(t *jwt.Token) (interface{}, error) {
		keyID, _ := t.Header["kid"].(string)
		raw, err := resolveKey(ctx, provider, keyID, false)
		if err != nil {
			return nil, err
		}
		alg := t.Method.Alg()
		if alg == AlgHS256 {
			if isPEM(raw) {
				return nil, ErrInvalidKey
			}
			return raw, nil
		}
		parsed, err := parsePEMKey(raw)
		if err != nil || algorithmOf(parsed.public) != alg {
			return nil, ErrInvalidKey
		}
		return parsed.public, nil
	}
}
