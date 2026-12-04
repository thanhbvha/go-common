// Package ginlimit adapts checked rate limiting to gin.
package ginlimit

import (
	"github.com/gin-gonic/gin"
	"github.com/thanhbvha/go-common/v2/internal/httpkit"
	"github.com/thanhbvha/go-common/v2/ratelimit"
	ginresp "github.com/thanhbvha/go-common/v2/web/response/gin"
)

type KeyGenerator func(*gin.Context) string

// DefaultKeyGenerator uses the framework resolver (configure trusted proxies before
// serving) and buckets IPv6 by /64.
func DefaultKeyGenerator(c *gin.Context) string { return httpkit.NormalizeIPKey(c.ClientIP()) }
func Middleware(limiter ratelimit.Limiter, cfg ratelimit.MiddlewareConfig, keyGen KeyGenerator) (gin.HandlerFunc, error) {
	if err := ratelimit.ValidateMiddleware(limiter, cfg); err != nil {
		return nil, err
	}
	if keyGen == nil {
		keyGen = DefaultKeyGenerator
	}
	return func(c *gin.Context) {
		d := cfg.Check(c.Request.Context(), limiter, keyGen(c))
		d.SetHeaders(c.Header)
		if !d.Proceed {
			ginresp.Error(c, d.Status, d.Message)
			c.Abort()
			return
		}
		c.Next()
	}, nil
}
