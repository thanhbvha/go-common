// Package nethttplimit provides checked HTTP rate-limit middleware.
package nethttplimit

import (
	"net/http"

	"github.com/thanhbvha/go-common/v2/internal/httpkit"
	"github.com/thanhbvha/go-common/v2/ratelimit"
	httpresp "github.com/thanhbvha/go-common/v2/web/response/nethttp"
)

const (
	headerLimit     = ratelimit.HeaderLimit
	headerRemaining = ratelimit.HeaderRemaining
	headerReset     = ratelimit.HeaderReset
)

type KeyGenerator func(*http.Request) string

// DefaultKeyGenerator ignores untrusted forwarding headers and buckets IPv6 by /64.
func DefaultKeyGenerator(r *http.Request) string { return httpkit.RateLimitKey(r) }

func Middleware(limiter ratelimit.Limiter, cfg ratelimit.MiddlewareConfig, keyGen KeyGenerator) (func(http.Handler) http.Handler, error) {
	if err := ratelimit.ValidateMiddleware(limiter, cfg); err != nil {
		return nil, err
	}
	if keyGen == nil {
		keyGen = DefaultKeyGenerator
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			d := cfg.Check(r.Context(), limiter, keyGen(r))
			d.SetHeaders(w.Header().Set)
			if !d.Proceed {
				_ = httpresp.Error(w, r, d.Status, d.Message)
				return
			}
			next.ServeHTTP(w, r)
		})
	}, nil
}
