// Package fiberhealth exposes health check handlers for Fiber.
package fiberhealth

import (
	"github.com/gofiber/fiber/v2"
	"github.com/thanhbvha/go-common/v2/health"
)

// Handler handles GET /health — runs all checks.
func Handler(c *health.Checker) fiber.Handler {
	return func(ctx *fiber.Ctx) error {
		r := c.CheckHealth(ctx.UserContext())
		return ctx.Status(r.HTTPStatus()).JSON(r)
	}
}

// ReadyHandler handles GET /ready — runs readiness checks only.
func ReadyHandler(c *health.Checker) fiber.Handler {
	return func(ctx *fiber.Ctx) error {
		r := c.CheckReadiness(ctx.UserContext())
		return ctx.Status(r.HTTPStatus()).JSON(r)
	}
}

// LiveHandler handles GET /live — runs liveness checks only.
func LiveHandler(c *health.Checker) fiber.Handler {
	return func(ctx *fiber.Ctx) error {
		r := c.CheckLiveness(ctx.UserContext())
		return ctx.Status(r.HTTPStatus()).JSON(r)
	}
}
