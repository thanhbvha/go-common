package main

import (
	"context"
	"encoding/json"
	"net/http"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/thanhbvha/go-common/v2/auth"
	nethttpauth "github.com/thanhbvha/go-common/v2/auth/middleware/nethttp"
	"github.com/thanhbvha/go-common/v2/utils/ctxkey"
)

const (
	accessTokenLifetime  = 15 * time.Minute
	refreshTokenLifetime = 7 * 24 * time.Hour
)

// exampleClaims are application-defined claims. SessionID ("sid") ties the access
// token to a Redis session; the manager asks the session store about it on every
// request, so logging out or replaying a refresh token rejects the token at once.
type exampleClaims struct {
	UserID    string `json:"user_id"`
	Role      string `json:"role"`
	SessionID string `json:"sid"`
	jwt.RegisteredClaims
}

type refreshRequest struct {
	SessionID    string `json:"session_id"`
	RefreshToken string `json:"refresh_token"`
}

func runGenericDemo() error {
	secret, err := requiredEnv("AUTH_JWT_SECRET")
	if err != nil {
		return err
	}
	client, err := connectRedis()
	if err != nil {
		return err
	}
	defer client.Close()
	sessions, err := auth.NewRedisSessionStore(auth.SessionStoreOptions{Redis: client, Namespace: "example:auth"})
	if err != nil {
		return err
	}
	manager, err := newGenericManager(secret, sessions)
	if err != nil {
		return err
	}
	limit, err := authRateLimit(client, 10)
	if err != nil {
		return err
	}
	handler, err := newGenericHandler(sessions, manager, limit)
	if err != nil {
		return err
	}
	runHTTPServer("generic Redis session net/http", &http.Server{Addr: address, Handler: handler, ReadHeaderTimeout: 5 * time.Second})
	return nil
}

func newGenericManager(secret string, sessions auth.RevocationChecker) (auth.ContextGenericManager[*exampleClaims], error) {
	return auth.NewGenericManagerWithOptions(auth.GenericManagerOptions[*exampleClaims]{
		SecretKey:   secret,
		Revocation:  sessions,
		Issuer:      exampleIssuer,
		Audience:    []string{exampleAudience},
		Leeway:      30 * time.Second,
		MaxLifetime: accessTokenLifetime,
		// With custom claims the manager cannot know which field names the session,
		// so the application says so. The checker is asked about this value, not the jti.
		TokenID: func(c *exampleClaims) (string, error) { return c.SessionID, nil },
	})
}

// newGenericHandler builds the routes; limit throttles login and refresh.
func newGenericHandler(sessions *auth.RedisSessionStore, manager auth.ContextGenericManager[*exampleClaims], limit func(http.Handler) http.Handler) (http.Handler, error) {
	validator, err := auth.NewGenericTokenValidator(manager, func() *exampleClaims { return &exampleClaims{} }, nil)
	if err != nil {
		return nil, err
	}
	authenticate := nethttpauth.GenericMiddleware(validator)
	// Authorize works on whatever type the authentication middleware stored; for
	// custom claims, write the policy against them.
	adminOnly := nethttpauth.Authorize(func(c *exampleClaims) bool { return auth.RoleAllowed(c.Role, "admin") })

	mux := http.NewServeMux()
	mux.Handle("POST /login", limit(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, ok := demoUser(r.URL.Query().Get("user"))
		if !ok {
			http.Error(w, "Unknown demo user", http.StatusUnauthorized)
			return
		}
		session, err := sessions.Create(r.Context(), user.ID, refreshTokenLifetime)
		if err != nil {
			status, message := auth.HTTPStatus(err)
			http.Error(w, message, status)
			return
		}
		token, _, err := issueGenericAccessToken(r.Context(), manager, user.ID, user.Role, session.ID)
		if err != nil {
			_ = sessions.Revoke(r.Context(), session.ID)
			http.Error(w, "Token issuance failed", http.StatusInternalServerError)
			return
		}
		writeTokens(w, token, session)
	})))
	mux.Handle("POST /refresh", limit(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request refreshRequest
		decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096))
		decoder.DisallowUnknownFields()
		if err := decoder.Decode(&request); err != nil || request.SessionID == "" || request.RefreshToken == "" {
			http.Error(w, "Invalid refresh request", http.StatusBadRequest)
			return
		}
		session, err := sessions.Rotate(r.Context(), request.SessionID, request.RefreshToken)
		if err != nil {
			// 503 when Redis is down (the client keeps its token and retries),
			// 401 for a bad, replayed or exhausted refresh token.
			status, message := auth.HTTPStatus(err)
			http.Error(w, message, status)
			return
		}
		// Read the role from the identity store, not from the old token, so a role
		// change takes effect at the next refresh.
		user, ok := demoUserByID(session.Subject)
		if !ok {
			_ = sessions.Revoke(r.Context(), session.ID)
			http.Error(w, "Unknown user", http.StatusUnauthorized)
			return
		}
		token, _, err := issueGenericAccessToken(r.Context(), manager, user.ID, user.Role, session.ID)
		if err != nil {
			http.Error(w, "Token issuance failed; sign in again", http.StatusInternalServerError)
			return
		}
		writeTokens(w, token, session)
	})))
	profile := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		claims, ok := genericClaimsFromContext(r.Context())
		if !ok {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"claims": claims, "stack": "net/http"})
	})
	mux.Handle("GET /api/profile", authenticate(profile))
	mux.Handle("GET /api/admin", authenticate(adminOnly(profile)))
	mux.Handle("POST /logout", authenticate(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		claims, ok := genericClaimsFromContext(r.Context())
		if !ok {
			http.Error(w, "Unauthorized", http.StatusUnauthorized)
			return
		}
		if err := sessions.Revoke(r.Context(), claims.SessionID); err != nil {
			status, message := auth.HTTPStatus(err)
			http.Error(w, message, status)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { setNoStore(w.Header()); mux.ServeHTTP(w, r) }), nil
}

func writeTokens(w http.ResponseWriter, accessToken string, session *auth.RefreshSession) {
	writeJSON(w, http.StatusOK, map[string]any{
		"access_token": accessToken, "refresh_token": session.RefreshToken, "session_id": session.ID,
		"token_type": "Bearer", "expires_in": int(accessTokenLifetime.Seconds()),
	})
}

func issueGenericAccessToken(ctx context.Context, manager auth.ContextGenericManager[*exampleClaims], userID, role, sessionID string) (string, *exampleClaims, error) {
	now := time.Now()
	id, err := randomID()
	if err != nil {
		return "", nil, err
	}
	claims := &exampleClaims{UserID: userID, Role: role, SessionID: sessionID, RegisteredClaims: jwt.RegisteredClaims{ExpiresAt: jwt.NewNumericDate(now.Add(accessTokenLifetime)), IssuedAt: jwt.NewNumericDate(now), NotBefore: jwt.NewNumericDate(now), Issuer: exampleIssuer, Audience: jwt.ClaimStrings{exampleAudience}, Subject: userID, ID: id}}
	token, err := manager.GenerateTokenContext(ctx, claims)
	return token, claims, err
}

func genericClaimsFromContext(ctx context.Context) (*exampleClaims, bool) {
	value, ok := ctxkey.GetAuthClaims(ctx)
	if !ok {
		return nil, false
	}
	claims, ok := value.(*exampleClaims)
	return claims, ok && claims != nil
}
