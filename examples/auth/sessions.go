package main

import (
	"encoding/json"
	"net/http"
	"time"

	"github.com/thanhbvha/go-common/v2/auth"
	nethttpauth "github.com/thanhbvha/go-common/v2/auth/middleware/nethttp"
)

// The sessions demo is the recommended setup for the built-in claims: a standard
// Manager whose access tokens carry the session ID (UserInfo.SessionID) and ask
// the RedisSessionStore about it on every request (RevocationBySession).
//
//	POST /login?user=alice|bob   new session: access token + refresh token
//	POST /refresh                rotate the refresh token (10s grace for retries)
//	GET  /api/profile            authenticated
//	GET  /api/sessions           this user's active sessions ("your devices")
//	POST /logout                 end this session; its access tokens stop working
//	POST /logout-all             end every session of this user (password change, theft)
//
// At most three sessions per user stay alive; a fourth sign-in ends the one that
// would expire first.

const maxSessionsPerUser = 3

func runSessionsDemo() error {
	secret, err := requiredEnv("AUTH_JWT_SECRET")
	if err != nil {
		return err
	}
	client, err := connectRedis()
	if err != nil {
		return err
	}
	defer client.Close()
	sessions, err := auth.NewRedisSessionStore(auth.SessionStoreOptions{
		Redis:     client,
		Namespace: "example:sessions",
		// GracePeriod defaults to 10s: a refresh whose response was lost, or two
		// tabs refreshing at once, are retried instead of logging the user out.
		// Reusing a consumed token after the window still revokes the session.
		MaxSessionsPerSubject: maxSessionsPerUser,
	})
	if err != nil {
		return err
	}
	manager, err := newSessionManager(secret, sessions)
	if err != nil {
		return err
	}
	limit, err := authRateLimit(client, 10)
	if err != nil {
		return err
	}
	handler, err := newSessionsHandler(sessions, manager, limit)
	if err != nil {
		return err
	}
	runHTTPServer("Redis sessions net/http", &http.Server{Addr: address, Handler: handler, ReadHeaderTimeout: 5 * time.Second})
	return nil
}

func newSessionManager(secret string, sessions auth.RevocationChecker) (*auth.Manager, error) {
	return auth.NewManagerWithOptions(auth.ManagerOptions{
		SecretKey:   secret,
		Issuer:      exampleIssuer,
		Audience:    []string{exampleAudience},
		Leeway:      30 * time.Second,
		MaxLifetime: accessTokenLifetime,
		Revocation:  sessions,
		// The checker receives UserInfo.SessionID instead of the per-token jti, and
		// GenerateToken refuses a user without one.
		RevocationBySession: true,
	})
}

func newSessionsHandler(sessions *auth.RedisSessionStore, manager *auth.Manager, limit func(http.Handler) http.Handler) (http.Handler, error) {
	authenticate := nethttpauth.Middleware(manager)
	issue := func(w http.ResponseWriter, r *http.Request, user auth.UserInfo, session *auth.RefreshSession) {
		user.SessionID = session.ID
		token, err := manager.GenerateTokenContext(r.Context(), user, accessTokenLifetime)
		if err != nil {
			_ = sessions.Revoke(r.Context(), session.ID)
			http.Error(w, "Token issuance failed", http.StatusInternalServerError)
			return
		}
		writeTokens(w, token, session)
	}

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
		issue(w, r, user, session)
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
			status, message := auth.HTTPStatus(err)
			http.Error(w, message, status)
			return
		}
		user, ok := demoUserByID(session.Subject)
		if !ok {
			_ = sessions.Revoke(r.Context(), session.ID)
			http.Error(w, "Unknown user", http.StatusUnauthorized)
			return
		}
		issue(w, r, user, session)
	})))
	mux.Handle("GET /api/profile", authenticate(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, ok := userFromContext(r.Context())
		if !ok {
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"user": user})
	})))
	mux.Handle("GET /api/sessions", authenticate(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, ok := userFromContext(r.Context())
		if !ok {
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}
		list, err := sessions.ListSessions(r.Context(), user.ID)
		if err != nil {
			status, message := auth.HTTPStatus(err)
			http.Error(w, message, status)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"current": user.SessionID, "sessions": list})
	})))
	mux.Handle("POST /logout", authenticate(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, ok := userFromContext(r.Context())
		if !ok {
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}
		if err := sessions.Revoke(r.Context(), user.SessionID); err != nil {
			status, message := auth.HTTPStatus(err)
			http.Error(w, message, status)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})))
	mux.Handle("POST /logout-all", authenticate(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, ok := userFromContext(r.Context())
		if !ok {
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}
		if err := sessions.RevokeSubject(r.Context(), user.ID); err != nil {
			status, message := auth.HTTPStatus(err)
			http.Error(w, message, status)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { setNoStore(w.Header()); mux.ServeHTTP(w, r) }), nil
}
