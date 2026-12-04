// Package fiberauth provides JWT authentication middleware for Fiber.
package fiberauth

import (
	"github.com/gofiber/fiber/v2"
	"github.com/thanhbvha/go-common/v2/auth"
	"github.com/thanhbvha/go-common/v2/auth/middleware/internal/authhttp"
	"github.com/thanhbvha/go-common/v2/utils/ctxkey"
	fiberresp "github.com/thanhbvha/go-common/v2/web/response/fiber"
)

const missingTokenMessage = "Missing or invalid Authorization header"

// Middleware creates a Fiber middleware to protect routes using standard JWT.
// It panics at construction if manager is nil, so a wiring mistake surfaces at
// startup instead of as 401s in production.
func Middleware(manager *auth.Manager) fiber.Handler {
	if manager == nil {
		panic("fiberauth: Middleware requires a non-nil *auth.Manager")
	}
	return func(c *fiber.Ctx) error {
		tokenString := extractTokenFromFiber(c)
		if tokenString == "" {
			return reject(c, fiber.StatusUnauthorized, missingTokenMessage, authhttp.ChallengeMissing)
		}

		claims, err := manager.ValidateTokenContext(c.UserContext(), tokenString)
		if err != nil {
			status, message := authhttp.Failure(err)
			return reject(c, status, message, authhttp.ChallengeFor(status))
		}

		// Store UserInfo in Fiber's context for downstream handlers
		// Note: Fiber's Locals expects string keys, but we can use our ctxkey constants as strings
		userInfo := &claims.UserInfo
		c.Locals(ctxkey.LocalUserInfo, userInfo)
		c.Locals(ctxkey.LocalAuthClaims, claims.RegisteredClaims)
		ctx := ctxkey.SetAuthClaims(c.UserContext(), claims.RegisteredClaims)
		c.SetUserContext(ctxkey.SetUserInfo(ctx, userInfo))

		return c.Next()
	}
}

// GenericMiddleware protects Fiber routes with a generic token validator. The
// validated value is available from both Locals and UserContext. It panics at
// construction if validator is nil.
func GenericMiddleware[T any](validator auth.ContextTokenValidator[T]) fiber.Handler {
	if validator == nil {
		panic("fiberauth: GenericMiddleware requires a non-nil validator")
	}
	return func(c *fiber.Ctx) error {
		tokenString := extractTokenFromFiber(c)
		if tokenString == "" {
			return reject(c, fiber.StatusUnauthorized, missingTokenMessage, authhttp.ChallengeMissing)
		}

		claims, err := validator.ValidateRequestToken(c.UserContext(), tokenString)
		if err != nil {
			status, message := authhttp.Failure(err)
			return reject(c, status, message, authhttp.ChallengeFor(status))
		}

		c.Locals(ctxkey.LocalUserInfo, claims)
		c.Locals(ctxkey.LocalAuthClaims, claims)
		ctx := ctxkey.SetAuthClaims(c.UserContext(), claims)
		c.SetUserContext(ctxkey.SetUserInfo(ctx, claims))
		return c.Next()
	}
}

// EncryptedMiddleware creates a Fiber middleware to protect routes using Encrypted JWT.
// aadExtractor is an optional function to extract Dynamic AAD (e.g., from a Session ID cookie).
// It panics at construction if manager is nil.
func EncryptedMiddleware(manager *auth.EncryptedManager, aadExtractor func(c *fiber.Ctx) []byte) fiber.Handler {
	if manager == nil {
		panic("fiberauth: EncryptedMiddleware requires a non-nil *auth.EncryptedManager")
	}
	return func(c *fiber.Ctx) error {
		tokenString := extractTokenFromFiber(c)
		if tokenString == "" {
			return reject(c, fiber.StatusUnauthorized, missingTokenMessage, authhttp.ChallengeMissing)
		}

		var aad []byte
		if aadExtractor != nil {
			aad = aadExtractor(c)
		}

		details, err := manager.ValidateTokenDetailsContext(c.UserContext(), tokenString, aad)
		if err != nil {
			status, message := authhttp.Failure(err)
			return reject(c, status, message, authhttp.ChallengeFor(status))
		}

		userInfo := &details.UserInfo
		c.Locals(ctxkey.LocalUserInfo, userInfo)
		c.Locals(ctxkey.LocalAuthClaims, details.RegisteredClaims)
		ctx := ctxkey.SetAuthClaims(c.UserContext(), details.RegisteredClaims)
		c.SetUserContext(ctxkey.SetUserInfo(ctx, userInfo))

		return c.Next()
	}
}

func extractTokenFromFiber(c *fiber.Ctx) string {
	return authhttp.BearerToken(c.Get("Authorization"))
}

func reject(c *fiber.Ctx, status int, message, challenge string) error {
	if challenge != "" {
		c.Set("WWW-Authenticate", challenge)
	}
	return fiberresp.Error(c, status, message)
}

// Authorize runs after a fiberauth middleware and lets the request continue only
// if allow accepts the identity that middleware stored (T must be the stored
// type: *auth.UserInfo for Middleware and EncryptedMiddleware, the claims type
// for GenericMiddleware). No identity gives 401, a rejected or wrongly typed
// one 403. It panics at construction if allow is nil.
func Authorize[T any](allow func(T) bool) fiber.Handler {
	if allow == nil {
		panic("fiberauth: Authorize requires a non-nil policy")
	}
	return func(c *fiber.Ctx) error {
		stored, found := ctxkey.GetUserInfo(c.UserContext())
		if status, message, challenge := authhttp.Authorize(stored, found, allow); status != 0 {
			return reject(c, status, message, challenge)
		}
		return c.Next()
	}
}

// RequireRole allows only users whose role is one of roles; see Authorize.
// It panics at construction if no role is given.
func RequireRole(roles ...string) fiber.Handler {
	if len(roles) == 0 {
		panic("fiberauth: RequireRole requires at least one role")
	}
	return Authorize(func(user *auth.UserInfo) bool { return auth.UserHasRole(user, roles...) })
}
