package auth

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"encoding/json"
	"github.com/golang-jwt/jwt/v5"
)

const (
	DefaultMaxTokenSize   = 16 * 1024
	DefaultMaxPayloadSize = 8 * 1024
)

// Clock returns the current time. Supplying one makes token lifetime behavior
// deterministic in tests and centralizes clock-skew handling.
type Clock func() time.Time

// RevocationChecker checks whether a token ID has been revoked. Redis-backed
// GenericManager implementations satisfy this interface directly.
type RevocationChecker interface {
	IsRevoked(ctx context.Context, tokenID string) (bool, error)
}

// ManagerOptions configures standard JWT issuance and validation.
//
// Issuer and Audience are required so a token minted for one service or
// purpose cannot be replayed against another that shares a key. Set
// AllowUnboundTokens only for a single-purpose deployment that accepts that.
// RevocationBySession makes the Revocation checker receive UserInfo.SessionID
// (for example a RedisSessionStore) instead of the per-token jti.
type ManagerOptions struct {
	SecretKey           string
	SigningKeys         KeyProvider
	Revocation          RevocationChecker
	RevocationBySession bool
	Issuer              string
	Audience            []string
	AllowUnboundTokens  bool
	Leeway              time.Duration
	MaxLifetime         time.Duration
	Clock               Clock
	MaxTokenSize        int
	MaxPayloadSize      int
}

// EncryptedManagerOptions configures encrypted JWT issuance and validation.
// Issuer, Audience and RevocationBySession behave as in ManagerOptions.
//
// SigningKeys may hold RS256, ES256 or EdDSA keys (see KeyMaterial): the
// issuer holds the private key, and a service that only reads tokens holds the
// public key plus the AES key. It can decrypt payloads but cannot sign, so it
// cannot mint a token that another service would accept. Public-key encryption
// of the payload (JWE) is not supported: whoever may read a payload needs the
// AES key.
//
// Payloads use AES-GCM with random 96-bit nonces: a process refuses to
// encrypt with one key more than 2^32 times (ErrKeyUsageExceeded). The count is
// per process, so rotate EncryptionKeys often enough that the whole fleet stays
// below that figure.
type EncryptedManagerOptions struct {
	SecretKey           string
	AESKey              string
	SigningKeys         KeyProvider
	EncryptionKeys      KeyProvider
	Revocation          RevocationChecker
	RevocationBySession bool
	AADPolicy           AADPolicy
	Issuer              string
	Audience            []string
	AllowUnboundTokens  bool
	Leeway              time.Duration
	MaxLifetime         time.Duration
	Clock               Clock
	MaxTokenSize        int
	MaxPayloadSize      int
}

func normalizeTokenOptions(issuer string, audience []string, leeway, maxLifetime time.Duration, clock Clock, allowUnbound bool) (string, []string, time.Duration, time.Duration, Clock, error) {
	if leeway < 0 || maxLifetime < 0 {
		return "", nil, 0, 0, nil, ErrInvalidDuration
	}
	if !allowUnbound && (strings.TrimSpace(issuer) == "" || len(audience) == 0) {
		return "", nil, 0, 0, nil, ErrIssuerAudienceRequired
	}
	for _, expected := range audience {
		if strings.TrimSpace(expected) == "" {
			return "", nil, 0, 0, nil, ErrIssuerAudienceRequired
		}
	}
	if clock == nil {
		clock = time.Now
	}
	return issuer, append([]string(nil), audience...), leeway, maxLifetime, clock, nil
}

// validateSessionBinding rejects RevocationBySession without a checker, which
// would silently disable revocation.
func validateSessionBinding(bySession bool, checker RevocationChecker) error {
	if bySession && checker == nil {
		return ErrSessionBindingNeedsRevocation
	}
	return nil
}

// revocationID returns what the RevocationChecker is asked about: the token's
// jti, or the session ID the token is bound to.
func revocationID(bySession bool, sessionID, jti string) (string, error) {
	if !bySession {
		return jti, nil
	}
	if strings.TrimSpace(sessionID) == "" {
		return "", ErrInvalidToken
	}
	return sessionID, nil
}

func parserOptions(issuer string, audience []string, leeway time.Duration, clock Clock, methods []string) []jwt.ParserOption {
	options := []jwt.ParserOption{
		jwt.WithValidMethods(methods),
		jwt.WithTimeFunc(clock),
		jwt.WithExpirationRequired(),
		jwt.WithIssuedAt(),
	}
	if issuer != "" {
		options = append(options, jwt.WithIssuer(issuer))
	}
	if len(audience) > 0 {
		options = append(options, jwt.WithAllAudiences(audience...))
	}
	if leeway > 0 {
		options = append(options, jwt.WithLeeway(leeway))
	}
	return options
}

func validateLifetime(duration, maxLifetime time.Duration) error {
	if duration <= 0 {
		return ErrInvalidDuration
	}
	if maxLifetime > 0 && duration > maxLifetime {
		return errors.Join(ErrInvalidDuration, errors.New("auth: token lifetime exceeds configured maximum"))
	}
	return nil
}

func newTokenID() (string, error) {
	value := make([]byte, 16)
	if _, err := rand.Read(value); err != nil {
		return "", fmt.Errorf("auth: generate token ID: %w", err)
	}
	return hex.EncodeToString(value), nil
}

func validateUserClaims(user UserInfo, claims jwt.RegisteredClaims, maxLifetime time.Duration) error {
	if strings.TrimSpace(user.ID) == "" || claims.ExpiresAt == nil || claims.IssuedAt == nil || claims.NotBefore == nil {
		return ErrInvalidToken
	}
	if strings.TrimSpace(claims.Subject) == "" || claims.Subject != user.ID || strings.TrimSpace(claims.ID) == "" {
		return ErrInvalidToken
	}
	if claims.ExpiresAt.Before(claims.IssuedAt.Time) || claims.ExpiresAt.Before(claims.NotBefore.Time) {
		return ErrInvalidToken
	}
	if maxLifetime > 0 && claims.ExpiresAt.Sub(claims.IssuedAt.Time) > maxLifetime {
		return ErrInvalidToken
	}
	return nil
}

func checkRevocation(ctx context.Context, checker RevocationChecker, tokenID string) error {
	if checker == nil {
		return nil
	}
	revoked, err := checker.IsRevoked(ctx, tokenID)
	if err != nil {
		return classifyRevocationError(err)
	}
	if revoked {
		return ErrTokenRevoked
	}
	return nil
}

func classifyRevocationError(err error) error {
	if errors.Is(err, ErrAuthBackendUnavailable) {
		return err
	}
	// A checker may also reject a malformed session identity. These remain
	// credential failures, while dependency failures preserve both identities.
	for _, credential := range []error{ErrInvalidToken, ErrExpiredToken, ErrTokenRevoked, ErrInvalidRefreshToken, ErrRefreshReplay, ErrSessionExhausted, ErrInvalidIdentity} {
		if errors.Is(err, credential) {
			return err
		}
	}
	return fmt.Errorf("%w: %w", ErrAuthBackendUnavailable, err)
}

func normalizeSizeLimit(value, fallback int) int {
	if value <= 0 {
		return fallback
	}
	return value
}

func validatePayloadSize(value any, maxSize int) error {
	payload, err := json.Marshal(value)
	if err != nil {
		return fmt.Errorf("auth: marshal payload: %w", err)
	}
	if len(payload) > maxSize {
		return ErrPayloadTooLarge
	}
	return nil
}
