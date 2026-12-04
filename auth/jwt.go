// Package auth provides enterprise-grade authentication tools.
// It supports standard JWT and encrypted JWT with optional contextual AAD
// binding. Applications must still apply TLS, secure storage, XSS/CSRF controls,
// rotation, and revocation policies.
package auth

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/golang-jwt/jwt/v5"
)

var (
	// ErrAuthBackendUnavailable identifies a failed authentication dependency,
	// distinct from invalid credentials. HTTP adapters map it to generic 503.
	ErrAuthBackendUnavailable   = errors.New("auth: authentication backend unavailable")
	ErrInvalidToken             = errors.New("auth: invalid token")
	ErrExpiredToken             = errors.New("auth: token is expired")
	ErrTokenRevoked             = errors.New("auth: token is revoked")
	ErrInvalidKey               = errors.New("auth: invalid signing key")
	ErrInvalidDuration          = errors.New("auth: duration must be positive")
	ErrInvalidIdentity          = errors.New("auth: identity must not be empty")
	ErrRedisNotConfigured       = errors.New("auth: redis client is not configured")
	ErrTokenTooLarge            = errors.New("auth: token exceeds configured size limit")
	ErrPayloadTooLarge          = errors.New("auth: payload exceeds configured size limit")
	ErrInvalidManager           = errors.New("auth: manager is nil")
	ErrTokenIDExtractorRequired = errors.New("auth: token ID extractor is required for revocation")
	// ErrIssuerAudienceRequired is returned when a manager is built without an
	// issuer and audience and AllowUnboundTokens is not set.
	ErrIssuerAudienceRequired = errors.New("auth: issuer and audience are required (or set AllowUnboundTokens)")
	// ErrSessionBindingNeedsRevocation is returned when RevocationBySession is
	// set without a Revocation checker.
	ErrSessionBindingNeedsRevocation = errors.New("auth: RevocationBySession requires a Revocation checker")
	// ErrKeyUsageExceeded is returned when one AES-GCM key has encrypted 2^32
	// payloads in this process; rotate the encryption key.
	ErrKeyUsageExceeded = errors.New("auth: encryption key usage limit reached; rotate the key")
)

// Manager is the core component for standard JWT operations.
type Manager struct {
	signingKeys         KeyProvider
	revocation          RevocationChecker
	revocationBySession bool
	issuer              string
	audience            []string
	leeway              time.Duration
	maxLifetime         time.Duration
	clock               Clock
	maxTokenSize        int
	maxPayloadSize      int
	parser              *jwt.Parser
}

// NewManagerWithOptions creates a JWT manager with claim-validation policy.
func NewManagerWithOptions(opts ManagerOptions) (*Manager, error) {
	if opts.SigningKeys != nil && isNilValue(opts.SigningKeys) {
		return nil, ErrInvalidKey
	}
	if opts.Revocation != nil && isNilValue(opts.Revocation) {
		return nil, ErrInvalidManager
	}
	if opts.MaxTokenSize < 0 || opts.MaxPayloadSize < 0 {
		return nil, ErrInvalidDuration
	}
	provider := opts.SigningKeys
	if provider == nil {
		if len(opts.SecretKey) < 32 {
			return nil, ErrInvalidKey
		}
		var err error
		provider, err = singleKeyProvider(opts.SecretKey)
		if err != nil {
			return nil, err
		}
	}
	if err := validateSessionBinding(opts.RevocationBySession, opts.Revocation); err != nil {
		return nil, err
	}
	issuer, audience, leeway, maxLifetime, clock, err := normalizeTokenOptions(opts.Issuer, opts.Audience, opts.Leeway, opts.MaxLifetime, opts.Clock, opts.AllowUnboundTokens)
	if err != nil {
		return nil, err
	}
	return &Manager{
		signingKeys:         provider,
		revocation:          opts.Revocation,
		revocationBySession: opts.RevocationBySession,
		issuer:              issuer,
		audience:            audience,
		leeway:              leeway,
		maxLifetime:         maxLifetime,
		clock:               clock,
		maxTokenSize:        normalizeSizeLimit(opts.MaxTokenSize, DefaultMaxTokenSize),
		maxPayloadSize:      normalizeSizeLimit(opts.MaxPayloadSize, DefaultMaxPayloadSize),
		parser:              jwt.NewParser(parserOptions(issuer, audience, leeway, clock, signingAlgorithms)...),
	}, nil
}

// GenerateToken creates a signed JWT for the given user information.
func (m *Manager) GenerateToken(user UserInfo, duration time.Duration) (string, error) {
	return m.GenerateTokenContext(context.Background(), user, duration)
}

// GenerateTokenContext creates a signed JWT using the provider's active key.
func (m *Manager) GenerateTokenContext(ctx context.Context, user UserInfo, duration time.Duration) (string, error) {
	if m == nil {
		return "", ErrInvalidManager
	}
	if strings.TrimSpace(user.ID) == "" {
		return "", ErrInvalidIdentity
	}
	if err := validateLifetime(duration, m.maxLifetime); err != nil {
		return "", err
	}
	if m.revocationBySession && strings.TrimSpace(user.SessionID) == "" {
		return "", fmt.Errorf("%w: session ID is required", ErrInvalidIdentity)
	}
	if err := validatePayloadSize(user, m.maxPayloadSize); err != nil {
		return "", err
	}
	tokenID, err := newTokenID()
	if err != nil {
		return "", err
	}
	now := m.clock()
	key, err := currentKey(ctx, m.signingKeys, false)
	if err != nil {
		return "", err
	}
	claims := CustomClaims{
		UserInfo: user,
		RegisteredClaims: jwt.RegisteredClaims{
			ExpiresAt: jwt.NewNumericDate(now.Add(duration)),
			IssuedAt:  jwt.NewNumericDate(now),
			NotBefore: jwt.NewNumericDate(now),
			Issuer:    m.issuer,
			Audience:  jwt.ClaimStrings(m.audience),
			Subject:   user.ID,
			ID:        tokenID,
		},
	}

	signedToken, err := signToken(key, claims)
	if err != nil {
		return "", err
	}
	if len(signedToken) > m.maxTokenSize {
		return "", ErrTokenTooLarge
	}

	return signedToken, nil
}

// ValidateToken parses and validates a signed JWT string.
func (m *Manager) ValidateToken(tokenString string) (*CustomClaims, error) {
	return m.ValidateTokenContext(context.Background(), tokenString)
}

// ValidateTokenContext validates a token using the key selected by its kid.
func (m *Manager) ValidateTokenContext(ctx context.Context, tokenString string) (*CustomClaims, error) {
	if m == nil {
		return nil, ErrInvalidManager
	}
	if len(tokenString) == 0 {
		return nil, ErrInvalidToken
	}
	if len(tokenString) > m.maxTokenSize {
		return nil, ErrTokenTooLarge
	}
	token, err := m.parser.ParseWithClaims(tokenString, &CustomClaims{}, verificationKeyfunc(ctx, m.signingKeys))

	if err != nil {
		if errors.Is(err, jwt.ErrTokenExpired) {
			return nil, ErrExpiredToken
		}
		return nil, fmt.Errorf("%w: %w", ErrInvalidToken, err)
	}

	claims, ok := token.Claims.(*CustomClaims)
	if !ok || !token.Valid {
		return nil, ErrInvalidToken
	}
	if err := validatePayloadSize(claims.UserInfo, m.maxPayloadSize); err != nil {
		return nil, err
	}
	if err := validateUserClaims(claims.UserInfo, claims.RegisteredClaims, m.maxLifetime); err != nil {
		return nil, err
	}
	id, err := revocationID(m.revocationBySession, claims.UserInfo.SessionID, claims.ID)
	if err != nil {
		return nil, err
	}
	if err := checkRevocation(ctx, m.revocation, id); err != nil {
		return nil, err
	}

	return claims, nil
}
