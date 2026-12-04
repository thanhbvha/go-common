// Package ginauth provides JWT authentication middleware for Gin.
package ginauth

import (
	"github.com/gin-gonic/gin"
	"github.com/thanhbvha/go-common/v2/auth"
	"github.com/thanhbvha/go-common/v2/auth/middleware/internal/authhttp"
	"github.com/thanhbvha/go-common/v2/utils/ctxkey"
	ginresp "github.com/thanhbvha/go-common/v2/web/response/gin"
)

const missingTokenMessage = "Missing or invalid Authorization header"

// Middleware creates a Gin middleware to protect routes using standard JWT.
// It panics at construction if manager is nil, so a wiring mistake surfaces at
// startup instead of as 401s in production.
func Middleware(manager *auth.Manager) gin.HandlerFunc {
	if manager == nil {
		panic("ginauth: Middleware requires a non-nil *auth.Manager")
	}
	return func(c *gin.Context) {
		tokenString := extractTokenFromGin(c)
		if tokenString == "" {
			reject(c, 401, missingTokenMessage, authhttp.ChallengeMissing)
			return
		}

		claims, err := manager.ValidateTokenContext(c.Request.Context(), tokenString)
		if err != nil {
			status, message := authhttp.Failure(err)
			reject(c, status, message, authhttp.ChallengeFor(status))
			return
		}

		// Store UserInfo in Gin's context
		userInfo := &claims.UserInfo
		c.Set(ctxkey.LocalUserInfo, userInfo)
		c.Set(ctxkey.LocalAuthClaims, claims.RegisteredClaims)
		ctx := ctxkey.SetAuthClaims(c.Request.Context(), claims.RegisteredClaims)
		c.Request = c.Request.WithContext(ctxkey.SetUserInfo(ctx, userInfo))
		c.Next()
	}
}

// GenericMiddleware protects Gin routes with a generic token validator. The
// validated value is available from both Gin and request contexts. It panics at
// construction if validator is nil.
func GenericMiddleware[T any](validator auth.ContextTokenValidator[T]) gin.HandlerFunc {
	if validator == nil {
		panic("ginauth: GenericMiddleware requires a non-nil validator")
	}
	return func(c *gin.Context) {
		tokenString := extractTokenFromGin(c)
		if tokenString == "" {
			reject(c, 401, missingTokenMessage, authhttp.ChallengeMissing)
			return
		}

		claims, err := validator.ValidateRequestToken(c.Request.Context(), tokenString)
		if err != nil {
			status, message := authhttp.Failure(err)
			reject(c, status, message, authhttp.ChallengeFor(status))
			return
		}

		c.Set(ctxkey.LocalUserInfo, claims)
		c.Set(ctxkey.LocalAuthClaims, claims)
		ctx := ctxkey.SetAuthClaims(c.Request.Context(), claims)
		c.Request = c.Request.WithContext(ctxkey.SetUserInfo(ctx, claims))
		c.Next()
	}
}

// EncryptedMiddleware creates a Gin middleware to protect routes using Encrypted JWT.
// aadExtractor is an optional function to extract Dynamic AAD (e.g., from a Session ID cookie).
// It panics at construction if manager is nil.
func EncryptedMiddleware(manager *auth.EncryptedManager, aadExtractor func(c *gin.Context) []byte) gin.HandlerFunc {
	if manager == nil {
		panic("ginauth: EncryptedMiddleware requires a non-nil *auth.EncryptedManager")
	}
	return func(c *gin.Context) {
		tokenString := extractTokenFromGin(c)
		if tokenString == "" {
			reject(c, 401, missingTokenMessage, authhttp.ChallengeMissing)
			return
		}

		var aad []byte
		if aadExtractor != nil {
			aad = aadExtractor(c)
		}

		details, err := manager.ValidateTokenDetailsContext(c.Request.Context(), tokenString, aad)
		if err != nil {
			status, message := authhttp.Failure(err)
			reject(c, status, message, authhttp.ChallengeFor(status))
			return
		}

		userInfo := &details.UserInfo
		c.Set(ctxkey.LocalUserInfo, userInfo)
		c.Set(ctxkey.LocalAuthClaims, details.RegisteredClaims)
		ctx := ctxkey.SetAuthClaims(c.Request.Context(), details.RegisteredClaims)
		c.Request = c.Request.WithContext(ctxkey.SetUserInfo(ctx, userInfo))
		c.Next()
	}
}

func extractTokenFromGin(c *gin.Context) string {
	return authhttp.BearerToken(c.GetHeader("Authorization"))
}

func reject(c *gin.Context, status int, message, challenge string) {
	if challenge != "" {
		c.Header("WWW-Authenticate", challenge)
	}
	ginresp.Error(c, status, message)
	c.Abort()
}

// Authorize runs after a ginauth middleware and lets the request continue only
// if allow accepts the identity that middleware stored (T must be the stored
// type: *auth.UserInfo for Middleware and EncryptedMiddleware, the claims type
// for GenericMiddleware). No identity gives 401, a rejected or wrongly typed
// one 403. It panics at construction if allow is nil.
func Authorize[T any](allow func(T) bool) gin.HandlerFunc {
	if allow == nil {
		panic("ginauth: Authorize requires a non-nil policy")
	}
	return func(c *gin.Context) {
		stored, found := ctxkey.GetUserInfo(c.Request.Context())
		if status, message, challenge := authhttp.Authorize(stored, found, allow); status != 0 {
			reject(c, status, message, challenge)
			return
		}
		c.Next()
	}
}

// RequireRole allows only users whose role is one of roles; see Authorize.
// It panics at construction if no role is given.
func RequireRole(roles ...string) gin.HandlerFunc {
	if len(roles) == 0 {
		panic("ginauth: RequireRole requires at least one role")
	}
	return Authorize(func(user *auth.UserInfo) bool { return auth.UserHasRole(user, roles...) })
}
