package fiberlimit

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/thanhbvha/go-common/v2/ratelimit"
	"github.com/thanhbvha/go-common/v2/utils/ctxkey"
)

type stubLimiter struct {
	result *ratelimit.Result
	err    error
	key    string
	ctx    context.Context
}

func (s *stubLimiter) Allow(ctx context.Context, key string, _ ratelimit.Config) (*ratelimit.Result, error) {
	s.ctx, s.key = ctx, key
	return s.result, s.err
}

// serve runs one GET through the middleware and reports whether the handler ran.
// A preceding middleware stores a request ID in the user context so tests can
// confirm the limiter receives it.
func serve(t *testing.T, l ratelimit.Limiter, cfg ratelimit.MiddlewareConfig, keyGen KeyGenerator) (*http.Response, bool) {
	t.Helper()
	mw, err := Middleware(l, cfg, keyGen)
	if err != nil {
		t.Fatal(err)
	}
	called := false
	app := fiber.New()
	app.Use(func(c *fiber.Ctx) error {
		c.SetUserContext(ctxkey.SetRequestID(c.UserContext(), "req-limit"))
		return c.Next()
	})
	app.Use(mw)
	app.Get("/", func(c *fiber.Ctx) error { called = true; return c.SendStatus(http.StatusNoContent) })
	resp, err := app.Test(httptest.NewRequest(http.MethodGet, "/", nil))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp, called
}

func policy(p ratelimit.FailurePolicy) ratelimit.MiddlewareConfig {
	return ratelimit.MiddlewareConfig{Policy: ratelimit.Config{Limit: 5, Window: time.Minute}, FailurePolicy: p}
}

func TestAllowsAndSetsHeaders(t *testing.T) {
	l := &stubLimiter{result: &ratelimit.Result{Allowed: true, Remaining: 4, ResetAfter: time.Minute}}

	resp, called := serve(t, l, policy(ratelimit.FailClosed), nil)

	if !called || resp.StatusCode != http.StatusNoContent || l.key == "" {
		t.Fatalf("called=%v status=%d key=%q", called, resp.StatusCode, l.key)
	}
	if id, _ := ctxkey.GetRequestID(l.ctx); id != "req-limit" {
		t.Fatalf("limiter request ID = %q", id)
	}
	h := resp.Header
	if h.Get("X-RateLimit-Limit") != "5" || h.Get("X-RateLimit-Remaining") != "4" || h.Get("Retry-After") != "" {
		t.Fatalf("headers = %#v", h)
	}
	if _, err := strconv.ParseInt(h.Get("X-RateLimit-Reset"), 10, 64); err != nil {
		t.Fatalf("invalid reset header: %v", err)
	}
}

func TestRejectsWhenQuotaExhausted(t *testing.T) {
	l := &stubLimiter{result: &ratelimit.Result{Allowed: false, ResetAfter: 1500 * time.Millisecond}}

	resp, called := serve(t, l, policy(ratelimit.FailClosed), func(*fiber.Ctx) string { return "user-1" })

	if called || resp.StatusCode != http.StatusTooManyRequests || l.key != "user-1" {
		t.Fatalf("called=%v status=%d key=%q", called, resp.StatusCode, l.key)
	}
	if resp.Header.Get("Retry-After") != "2" || resp.Header.Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("headers = %#v", resp.Header)
	}
}

func TestEmptyKeyIsLimitedNotBypassed(t *testing.T) {
	l := &stubLimiter{result: &ratelimit.Result{Allowed: false, ResetAfter: time.Second}}

	resp, called := serve(t, l, policy(ratelimit.FailOpen), func(*fiber.Ctx) string { return "" })

	if called || resp.StatusCode != http.StatusTooManyRequests || l.key == "" {
		t.Fatalf("called=%v status=%d key=%q", called, resp.StatusCode, l.key)
	}
}

func TestBackendFailurePolicy(t *testing.T) {
	for _, tc := range []struct {
		name       string
		policy     ratelimit.FailurePolicy
		wantStatus int
		wantCalled bool
	}{
		{"open", ratelimit.FailOpen, http.StatusNoContent, true},
		{"closed", ratelimit.FailClosed, http.StatusServiceUnavailable, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observed := false
			cfg := policy(tc.policy)
			cfg.OnError = func(context.Context, error) { observed = true }

			resp, called := serve(t, &stubLimiter{err: errors.New("redis unavailable")}, cfg, nil)

			if resp.StatusCode != tc.wantStatus || called != tc.wantCalled || !observed {
				t.Fatalf("status=%d called=%v observed=%v", resp.StatusCode, called, observed)
			}
		})
	}
}

func TestMiddlewareValidation(t *testing.T) {
	if _, err := Middleware(&stubLimiter{}, policy(0), nil); err == nil {
		t.Fatal("missing failure policy accepted")
	}
	if _, err := Middleware(nil, policy(ratelimit.FailClosed), nil); err == nil {
		t.Fatal("nil limiter accepted")
	}
	var typedNil *stubLimiter
	if _, err := Middleware(typedNil, policy(ratelimit.FailClosed), nil); err == nil {
		t.Fatal("typed-nil limiter accepted")
	}
}
