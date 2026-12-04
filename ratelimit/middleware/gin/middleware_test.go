package ginlimit

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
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
func serve(t *testing.T, l ratelimit.Limiter, cfg ratelimit.MiddlewareConfig, keyGen KeyGenerator, req *http.Request) (*httptest.ResponseRecorder, bool) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	mw, err := Middleware(l, cfg, keyGen)
	if err != nil {
		t.Fatal(err)
	}
	called := false
	router := gin.New()
	router.Use(mw)
	router.GET("/", func(c *gin.Context) { called = true; c.Status(http.StatusNoContent) })
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec, called
}

func policy(p ratelimit.FailurePolicy) ratelimit.MiddlewareConfig {
	return ratelimit.MiddlewareConfig{Policy: ratelimit.Config{Limit: 5, Window: time.Minute}, FailurePolicy: p}
}

func TestAllowsAndSetsHeaders(t *testing.T) {
	l := &stubLimiter{result: &ratelimit.Result{Allowed: true, Remaining: 4, ResetAfter: time.Minute}}
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.RemoteAddr = "192.0.2.10:1234"
	req = req.WithContext(ctxkey.SetRequestID(req.Context(), "req-limit"))

	rec, called := serve(t, l, policy(ratelimit.FailClosed), nil, req)

	if !called || rec.Code != http.StatusNoContent || l.key != "192.0.2.10" {
		t.Fatalf("called=%v status=%d key=%q", called, rec.Code, l.key)
	}
	if id, _ := ctxkey.GetRequestID(l.ctx); id != "req-limit" {
		t.Fatalf("limiter request ID = %q", id)
	}
	h := rec.Header()
	if h.Get("X-RateLimit-Limit") != "5" || h.Get("X-RateLimit-Remaining") != "4" || h.Get("Retry-After") != "" {
		t.Fatalf("headers = %#v", h)
	}
	if _, err := strconv.ParseInt(h.Get("X-RateLimit-Reset"), 10, 64); err != nil {
		t.Fatalf("invalid reset header: %v", err)
	}
}

func TestRejectsWhenQuotaExhausted(t *testing.T) {
	l := &stubLimiter{result: &ratelimit.Result{Allowed: false, ResetAfter: 1500 * time.Millisecond}}

	rec, called := serve(t, l, policy(ratelimit.FailClosed), func(*gin.Context) string { return "user-1" }, httptest.NewRequest(http.MethodGet, "/", nil))

	if called || rec.Code != http.StatusTooManyRequests {
		t.Fatalf("called=%v status=%d", called, rec.Code)
	}
	if rec.Header().Get("Retry-After") != "2" || rec.Header().Get("X-RateLimit-Remaining") != "0" {
		t.Fatalf("headers = %#v", rec.Header())
	}
}

func TestEmptyKeyIsLimitedNotBypassed(t *testing.T) {
	l := &stubLimiter{result: &ratelimit.Result{Allowed: false, ResetAfter: time.Second}}

	rec, called := serve(t, l, policy(ratelimit.FailOpen), func(*gin.Context) string { return "" }, httptest.NewRequest(http.MethodGet, "/", nil))

	if called || rec.Code != http.StatusTooManyRequests || l.key == "" {
		t.Fatalf("called=%v status=%d key=%q", called, rec.Code, l.key)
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

			rec, called := serve(t, &stubLimiter{err: errors.New("redis unavailable")}, cfg, nil, httptest.NewRequest(http.MethodGet, "/", nil))

			if rec.Code != tc.wantStatus || called != tc.wantCalled || !observed {
				t.Fatalf("status=%d called=%v observed=%v", rec.Code, called, observed)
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
