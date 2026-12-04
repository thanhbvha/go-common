// Package echolimit adapts checked rate limiting to echo.
package echolimit

import (
	"github.com/labstack/echo/v4"
	"github.com/thanhbvha/go-common/v2/internal/httpkit"
	"github.com/thanhbvha/go-common/v2/ratelimit"
	echoresp "github.com/thanhbvha/go-common/v2/web/response/echo"
)

type KeyGenerator func(echo.Context) string

// DefaultKeyGenerator uses the framework resolver (configure trusted proxies before
// serving) and buckets IPv6 by /64.
func DefaultKeyGenerator(c echo.Context) string { return httpkit.NormalizeIPKey(c.RealIP()) }
func Middleware(limiter ratelimit.Limiter, cfg ratelimit.MiddlewareConfig, keyGen KeyGenerator) (echo.MiddlewareFunc, error) {
	if err := ratelimit.ValidateMiddleware(limiter, cfg); err != nil {
		return nil, err
	}
	if keyGen == nil {
		keyGen = DefaultKeyGenerator
	}
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			d := cfg.Check(c.Request().Context(), limiter, keyGen(c))
			d.SetHeaders(c.Response().Header().Set)
			if !d.Proceed {
				return echoresp.Error(c, d.Status, d.Message)
			}
			return next(c)
		}
	}, nil
}
