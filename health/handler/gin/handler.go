// Package ginhealth exposes health check handlers for Gin.
package ginhealth

import (
	"github.com/gin-gonic/gin"
	"github.com/thanhbvha/go-common/v2/health"
)

// Handler handles GET /health for Gin.
func Handler(c *health.Checker) gin.HandlerFunc {
	return func(ctx *gin.Context) {
		r := c.CheckHealth(ctx.Request.Context())
		ctx.JSON(r.HTTPStatus(), r)
	}
}

// ReadyHandler handles GET /ready for Gin.
func ReadyHandler(c *health.Checker) gin.HandlerFunc {
	return func(ctx *gin.Context) {
		r := c.CheckReadiness(ctx.Request.Context())
		ctx.JSON(r.HTTPStatus(), r)
	}
}

// LiveHandler handles GET /live for Gin.
func LiveHandler(c *health.Checker) gin.HandlerFunc {
	return func(ctx *gin.Context) {
		r := c.CheckLiveness(ctx.Request.Context())
		ctx.JSON(r.HTTPStatus(), r)
	}
}
