// Package echoauth provides JWT authentication middleware for Echo.
package echoauth

import (
	"github.com/labstack/echo/v4"
	"github.com/thanhbvha/go-common/v2/auth"
	"github.com/thanhbvha/go-common/v2/auth/middleware/internal/authhttp"
	"github.com/thanhbvha/go-common/v2/utils/ctxkey"
	echoresp "github.com/thanhbvha/go-common/v2/web/response/echo"
)

const missingTokenMessage = "Missing or invalid Authorization header"

// Middleware creates an Echo middleware to protect routes using standard JWT.
// It panics at construction if manager is nil, so a wiring mistake surfaces at
// startup instead of as 401s in production.
func Middleware(manager *auth.Manager) echo.MiddlewareFunc {
	if manager == nil {
		panic("echoauth: Middleware requires a non-nil *auth.Manager")
	}
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			tokenString := extractTokenFromEcho(c)
			if tokenString == "" {
				return reject(c, 401, missingTokenMessage, authhttp.ChallengeMissing)
			}

			claims, err := manager.ValidateTokenContext(c.Request().Context(), tokenString)
			if err != nil {
				status, message := authhttp.Failure(err)
				return reject(c, status, message, authhttp.ChallengeFor(status))
			}

			// Store UserInfo in Echo's context
			userInfo := &claims.UserInfo
			c.Set(ctxkey.LocalUserInfo, userInfo)
			c.Set(ctxkey.LocalAuthClaims, claims.RegisteredClaims)
			ctx := ctxkey.SetAuthClaims(c.Request().Context(), claims.RegisteredClaims)
			c.SetRequest(c.Request().WithContext(ctxkey.SetUserInfo(ctx, userInfo)))
			return next(c)
		}
	}
}

// GenericMiddleware protects Echo routes with a generic token validator. The
// validated value is available from both Echo and request contexts. It panics at
// construction if validator is nil.
func GenericMiddleware[T any](validator auth.ContextTokenValidator[T]) echo.MiddlewareFunc {
	if validator == nil {
		panic("echoauth: GenericMiddleware requires a non-nil validator")
	}
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			tokenString := extractTokenFromEcho(c)
			if tokenString == "" {
				return reject(c, 401, missingTokenMessage, authhttp.ChallengeMissing)
			}

			claims, err := validator.ValidateRequestToken(c.Request().Context(), tokenString)
			if err != nil {
				status, message := authhttp.Failure(err)
				return reject(c, status, message, authhttp.ChallengeFor(status))
			}

			c.Set(ctxkey.LocalUserInfo, claims)
			c.Set(ctxkey.LocalAuthClaims, claims)
			ctx := ctxkey.SetAuthClaims(c.Request().Context(), claims)
			c.SetRequest(c.Request().WithContext(ctxkey.SetUserInfo(ctx, claims)))
			return next(c)
		}
	}
}

// EncryptedMiddleware creates an Echo middleware to protect routes using Encrypted JWT.
// aadExtractor is an optional function to extract Dynamic AAD (e.g., from a Session ID cookie).
// It panics at construction if manager is nil.
func EncryptedMiddleware(manager *auth.EncryptedManager, aadExtractor func(c echo.Context) []byte) echo.MiddlewareFunc {
	if manager == nil {
		panic("echoauth: EncryptedMiddleware requires a non-nil *auth.EncryptedManager")
	}
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			tokenString := extractTokenFromEcho(c)
			if tokenString == "" {
				return reject(c, 401, missingTokenMessage, authhttp.ChallengeMissing)
			}

			var aad []byte
			if aadExtractor != nil {
				aad = aadExtractor(c)
			}

			details, err := manager.ValidateTokenDetailsContext(c.Request().Context(), tokenString, aad)
			if err != nil {
				status, message := authhttp.Failure(err)
				return reject(c, status, message, authhttp.ChallengeFor(status))
			}

			userInfo := &details.UserInfo
			c.Set(ctxkey.LocalUserInfo, userInfo)
			c.Set(ctxkey.LocalAuthClaims, details.RegisteredClaims)
			ctx := ctxkey.SetAuthClaims(c.Request().Context(), details.RegisteredClaims)
			c.SetRequest(c.Request().WithContext(ctxkey.SetUserInfo(ctx, userInfo)))
			return next(c)
		}
	}
}

func extractTokenFromEcho(c echo.Context) string {
	return authhttp.BearerToken(c.Request().Header.Get("Authorization"))
}

func reject(c echo.Context, status int, message, challenge string) error {
	if challenge != "" {
		c.Response().Header().Set("WWW-Authenticate", challenge)
	}
	return echoresp.Error(c, status, message)
}

// Authorize runs after an echoauth middleware and lets the request continue only
// if allow accepts the identity that middleware stored (T must be the stored
// type: *auth.UserInfo for Middleware and EncryptedMiddleware, the claims type
// for GenericMiddleware). No identity gives 401, a rejected or wrongly typed
// one 403. It panics at construction if allow is nil.
func Authorize[T any](allow func(T) bool) echo.MiddlewareFunc {
	if allow == nil {
		panic("echoauth: Authorize requires a non-nil policy")
	}
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			stored, found := ctxkey.GetUserInfo(c.Request().Context())
			if status, message, challenge := authhttp.Authorize(stored, found, allow); status != 0 {
				return reject(c, status, message, challenge)
			}
			return next(c)
		}
	}
}

// RequireRole allows only users whose role is one of roles; see Authorize.
// It panics at construction if no role is given.
func RequireRole(roles ...string) echo.MiddlewareFunc {
	if len(roles) == 0 {
		panic("echoauth: RequireRole requires at least one role")
	}
	return Authorize(func(user *auth.UserInfo) bool { return auth.UserHasRole(user, roles...) })
}
