// Package nethttpauth provides authentication middleware for the standard
// library's net/http package.
package nethttpauth

import (
	"net/http"

	"github.com/thanhbvha/go-common/v2/auth"
	"github.com/thanhbvha/go-common/v2/auth/middleware/internal/authhttp"
	"github.com/thanhbvha/go-common/v2/utils/ctxkey"
	httpresp "github.com/thanhbvha/go-common/v2/web/response/nethttp"
)

const missingTokenMessage = "Missing or invalid Authorization header"

// Middleware protects a net/http handler using standard JWT authentication.
// It panics at construction if manager is nil, so a wiring mistake surfaces at
// startup instead of as 401s in production.
func Middleware(manager *auth.Manager) func(http.Handler) http.Handler {
	if manager == nil {
		panic("nethttpauth: Middleware requires a non-nil *auth.Manager")
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tokenString := authhttp.BearerToken(r.Header.Get("Authorization"))
			if tokenString == "" {
				reject(w, r, http.StatusUnauthorized, missingTokenMessage, authhttp.ChallengeMissing)
				return
			}

			claims, err := manager.ValidateTokenContext(r.Context(), tokenString)
			if err != nil {
				status, message := authhttp.Failure(err)
				reject(w, r, status, message, authhttp.ChallengeFor(status))
				return
			}

			ctx := ctxkey.SetAuthClaims(r.Context(), claims.RegisteredClaims)
			ctx = ctxkey.SetUserInfo(ctx, &claims.UserInfo)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// GenericMiddleware protects a net/http handler with a generic token
// validator. The validated claims are stored through ctxkey.SetUserInfo. It
// panics at construction if validator is nil.
func GenericMiddleware[T any](validator auth.ContextTokenValidator[T]) func(http.Handler) http.Handler {
	if validator == nil {
		panic("nethttpauth: GenericMiddleware requires a non-nil validator")
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tokenString := authhttp.BearerToken(r.Header.Get("Authorization"))
			if tokenString == "" {
				reject(w, r, http.StatusUnauthorized, missingTokenMessage, authhttp.ChallengeMissing)
				return
			}

			claims, err := validator.ValidateRequestToken(r.Context(), tokenString)
			if err != nil {
				status, message := authhttp.Failure(err)
				reject(w, r, status, message, authhttp.ChallengeFor(status))
				return
			}

			ctx := ctxkey.SetAuthClaims(r.Context(), claims)
			ctx = ctxkey.SetUserInfo(ctx, claims)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

// AADExtractor extracts dynamic Additional Authenticated Data from a request,
// such as an HttpOnly session cookie or a device header.
type AADExtractor func(*http.Request) []byte

// EncryptedMiddleware protects a net/http handler using encrypted JWT
// authentication and optional dynamic AAD token binding. It panics at
// construction if manager is nil.
func EncryptedMiddleware(manager *auth.EncryptedManager, aadExtractor AADExtractor) func(http.Handler) http.Handler {
	if manager == nil {
		panic("nethttpauth: EncryptedMiddleware requires a non-nil *auth.EncryptedManager")
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			tokenString := authhttp.BearerToken(r.Header.Get("Authorization"))
			if tokenString == "" {
				reject(w, r, http.StatusUnauthorized, missingTokenMessage, authhttp.ChallengeMissing)
				return
			}

			var aad []byte
			if aadExtractor != nil {
				aad = aadExtractor(r)
			}
			details, err := manager.ValidateTokenDetailsContext(r.Context(), tokenString, aad)
			if err != nil {
				status, message := authhttp.Failure(err)
				reject(w, r, status, message, authhttp.ChallengeFor(status))
				return
			}

			ctx := ctxkey.SetAuthClaims(r.Context(), details.RegisteredClaims)
			ctx = ctxkey.SetUserInfo(ctx, &details.UserInfo)
			next.ServeHTTP(w, r.WithContext(ctx))
		})
	}
}

func reject(w http.ResponseWriter, r *http.Request, status int, message, challenge string) {
	if challenge != "" {
		w.Header().Set("WWW-Authenticate", challenge)
	}
	_ = httpresp.Error(w, r, status, message)
}

// Authorize runs after a nethttpauth middleware and lets the request continue
// only if allow accepts the identity that middleware stored (T must be the
// stored type: *auth.UserInfo for Middleware and EncryptedMiddleware, the claims
// type for GenericMiddleware). No identity gives 401, a rejected or wrongly typed
// one 403. It panics at construction if allow is nil.
func Authorize[T any](allow func(T) bool) func(http.Handler) http.Handler {
	if allow == nil {
		panic("nethttpauth: Authorize requires a non-nil policy")
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			stored, found := ctxkey.GetUserInfo(r.Context())
			if status, message, challenge := authhttp.Authorize(stored, found, allow); status != 0 {
				reject(w, r, status, message, challenge)
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

// RequireRole allows only users whose role is one of roles; see Authorize.
// It panics at construction if no role is given.
func RequireRole(roles ...string) func(http.Handler) http.Handler {
	if len(roles) == 0 {
		panic("nethttpauth: RequireRole requires at least one role")
	}
	return Authorize(func(user *auth.UserInfo) bool { return auth.UserHasRole(user, roles...) })
}
