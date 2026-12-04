package main

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/thanhbvha/go-common/v2/auth"
	"github.com/thanhbvha/go-common/v2/ratelimit"
	nethttplimit "github.com/thanhbvha/go-common/v2/ratelimit/middleware/nethttp"
)

const (
	exampleIssuer   = "go-common-example"
	exampleAudience = "go-common-example-api"
)

// Demonstration identities only. A real service verifies credentials and loads
// the role from its identity store; it never lets the request choose who it is
// or what role it holds, which is what the ?user= parameter does in this demo.
var demoUsers = map[string]auth.UserInfo{
	"alice": {ID: "user-alice", Role: "admin", Email: "alice@example.com"},
	"bob":   {ID: "user-bob", Role: "user", Email: "bob@example.com"},
}

// demoUser resolves the ?user= parameter; an empty name means alice.
func demoUser(name string) (auth.UserInfo, bool) {
	if name == "" {
		name = "alice"
	}
	user, ok := demoUsers[name]
	return user, ok
}

// demoUserByID is the authoritative lookup refresh endpoints use to read the
// current role, so a role change takes effect at the next refresh.
func demoUserByID(id string) (auth.UserInfo, bool) {
	for _, user := range demoUsers {
		if user.ID == id {
			return user, true
		}
	}
	return auth.UserInfo{}, false
}

func requiredEnv(name string) (string, error) {
	value := os.Getenv(name)
	if value == "" {
		return "", errors.New(name + " is required")
	}
	return value, nil
}

func randomID() (string, error) {
	value := make([]byte, 24)
	if _, err := rand.Read(value); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(value), nil
}

// connectRedis dials AUTH_REDIS_ADDR (default 127.0.0.1:6379) and fails fast if
// Redis is unreachable.
func connectRedis() (*redis.Client, error) {
	addr := os.Getenv("AUTH_REDIS_ADDR")
	if addr == "" {
		addr = "127.0.0.1:6379"
	}
	client := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("AUTH_REDIS_PASSWORD")})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, fmt.Errorf("connect to Redis: %w", err)
	}
	return client, nil
}

// authRateLimit is the Redis-backed quota for login and refresh. It fails
// closed: if Redis is unavailable the endpoint refuses rather than running
// unthrottled.
func authRateLimit(client redis.UniversalClient, perMinute int) (func(http.Handler) http.Handler, error) {
	limiter, err := ratelimit.NewRedisLimiter(client, "example:auth:rate")
	if err != nil {
		return nil, err
	}
	return nethttplimit.Middleware(limiter, ratelimit.MiddlewareConfig{
		Policy:        ratelimit.Config{Limit: perMinute, Window: time.Minute},
		FailurePolicy: ratelimit.FailClosed,
	}, nil)
}

func setNoStore(header http.Header) {
	header.Set("Cache-Control", "no-store")
	header.Set("Pragma", "no-cache")
}
