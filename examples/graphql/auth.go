package main

import (
	"encoding/json"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/thanhbvha/go-common/v2/auth"
	nethttpauth "github.com/thanhbvha/go-common/v2/auth/middleware/nethttp"
)

const (
	exampleIssuer   = "go-common-graphql-example"
	exampleAudience = "go-common-graphql-example-api"
)

// authManager is nil when AUTH_JWT_SECRET is unset: the API then serves only
// anonymous requests and rejects any request that presents a token.
var authManager *auth.Manager

// newAuthManager returns (nil, nil) for an empty secret. A short secret is an error.
func newAuthManager(secret string) (*auth.Manager, error) {
	if secret == "" {
		return nil, nil
	}
	return auth.NewManagerWithOptions(auth.ManagerOptions{
		SecretKey:   secret,
		Issuer:      exampleIssuer,
		Audience:    []string{exampleAudience},
		MaxLifetime: time.Hour,
	})
}

// optionalAuth lets anonymous requests through and fully validates any request
// that sends an Authorization header, using the repository's auth middleware.
// A bad token is rejected with 401, never downgraded to anonymous. It wraps the
// core handler, so one implementation serves net/http, Fiber, Gin and Echo.
// Resolvers decide what anonymous callers may do (see graph.callerID).
func optionalAuth(manager *auth.Manager) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		// The repository middleware panics on a nil manager (wiring error), so with
		// no secret configured every presented token is simply rejected.
		protected := http.Handler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "Authentication is not configured", http.StatusUnauthorized)
		}))
		if manager != nil {
			protected = nethttpauth.Middleware(manager)(next)
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("Authorization") == "" {
				next.ServeHTTP(w, r)
				return
			}
			protected.ServeHTTP(w, r)
		})
	}
}

// devTokenHandler mints a short-lived token for the given user ID. It is a
// development convenience, mounted only with -development and a configured
// secret. Never expose a token endpoint like this in production.
func devTokenHandler(manager *auth.Manager) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
			return
		}
		id, err := strconv.Atoi(r.URL.Query().Get("user"))
		if err != nil || id < 1 {
			http.Error(w, "user must be a positive integer", http.StatusBadRequest)
			return
		}
		token, err := manager.GenerateTokenContext(r.Context(), auth.UserInfo{ID: strconv.Itoa(id)}, 15*time.Minute)
		if err != nil {
			http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Cache-Control", "no-store")
		_ = json.NewEncoder(w).Encode(map[string]string{"access_token": token, "token_type": "Bearer"})
	}
}

// mustAuthManager is for main only: a bad secret is a startup error.
func mustAuthManager(secret string) *auth.Manager {
	m, err := newAuthManager(secret)
	if err != nil {
		panic(errors.New("invalid AUTH_JWT_SECRET: need at least 32 characters"))
	}
	return m
}
