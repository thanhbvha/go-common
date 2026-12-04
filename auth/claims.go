package auth

import (
	"github.com/golang-jwt/jwt/v5"
)

// UserInfo represents the standard user information embedded in a token.
type UserInfo struct {
	ID string `json:"id"`
	// SessionID binds the access token to a RedisSessionStore session so that
	// revoking the session also rejects the token. Used with RevocationBySession.
	SessionID string                 `json:"sid,omitempty"`
	Role      string                 `json:"role,omitempty"`
	Email     string                 `json:"email,omitempty"`
	Metadata  map[string]interface{} `json:"metadata,omitempty"`
}

// CustomClaims represents standard JWT claims plus our custom UserInfo payload.
type CustomClaims struct {
	UserInfo UserInfo `json:"user_info"`
	jwt.RegisteredClaims
}

// TokenDetails is the normalized result of encrypted-token validation without
// exposing the ciphertext payload.
type TokenDetails struct {
	UserInfo         UserInfo
	RegisteredClaims jwt.RegisteredClaims
	Encrypted        bool
	EncryptionKeyID  string
	FormatVersion    int
}
