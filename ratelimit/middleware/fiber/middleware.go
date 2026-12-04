// Package fiberlimit adapts checked rate limiting to fiber.
package fiberlimit

import (
	"github.com/gofiber/fiber/v2"
	"github.com/thanhbvha/go-common/v2/internal/httpkit"
	"github.com/thanhbvha/go-common/v2/ratelimit"
	fiberresp "github.com/thanhbvha/go-common/v2/web/response/fiber"
)

type KeyGenerator func(*fiber.Ctx) string

// DefaultKeyGenerator uses the framework resolver (configure trusted proxies before
// serving) and buckets IPv6 by /64.
func DefaultKeyGenerator(c *fiber.Ctx) string { return httpkit.NormalizeIPKey(c.IP()) }
func Middleware(limiter ratelimit.Limiter, cfg ratelimit.MiddlewareConfig, keyGen KeyGenerator) (fiber.Handler, error) {
	if err := ratelimit.ValidateMiddleware(limiter, cfg); err != nil {
		return nil, err
	}
	if keyGen == nil {
		keyGen = DefaultKeyGenerator
	}
	return func(c *fiber.Ctx) error {
		d := cfg.Check(c.UserContext(), limiter, keyGen(c))
		d.SetHeaders(func(k, v string) { c.Set(k, v) })
		if !d.Proceed {
			return fiberresp.Error(c, d.Status, d.Message)
		}
		return c.Next()
	}, nil
}
