// Package echohealth exposes health check handlers for Echo.
package echohealth

import (
	"github.com/labstack/echo/v4"
	"github.com/thanhbvha/go-common/v2/health"
)

// Handler handles GET /health for Echo.
func Handler(c *health.Checker) echo.HandlerFunc {
	return func(ctx echo.Context) error {
		r := c.CheckHealth(ctx.Request().Context())
		return ctx.JSON(r.HTTPStatus(), r)
	}
}

// ReadyHandler handles GET /ready for Echo.
func ReadyHandler(c *health.Checker) echo.HandlerFunc {
	return func(ctx echo.Context) error {
		r := c.CheckReadiness(ctx.Request().Context())
		return ctx.JSON(r.HTTPStatus(), r)
	}
}

// LiveHandler handles GET /live for Echo.
func LiveHandler(c *health.Checker) echo.HandlerFunc {
	return func(ctx echo.Context) error {
		r := c.CheckLiveness(ctx.Request().Context())
		return ctx.JSON(r.HTTPStatus(), r)
	}
}
