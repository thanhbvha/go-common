// Package fiberlog provides request ID and access logging middleware for Fiber.
package fiberlog

import (
	"errors"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/thanhbvha/go-common/v2/internal/httpkit"
	"github.com/thanhbvha/go-common/v2/logger"
	"github.com/thanhbvha/go-common/v2/utils/ctxkey"
)

// Middleware creates a custom request logging middleware for Fiber
func Middleware() fiber.Handler {
	return func(c *fiber.Ctx) error {
		path := c.Path()
		// Skip logging for unnecessary paths
		if path == "/favicon.ico" || path == "/healthz" {
			return c.Next()
		}

		start := time.Now()

		// Execute next request
		err := c.Next()

		duration := time.Since(start)

		// Prefer the ID validated by RequestIDMiddleware; the raw header is untrusted.
		requestID, _ := c.Locals("request_id").(string)
		if requestID == "" {
			requestID = c.Get(httpkit.RequestIDHeader)
		}

		// Fiber's error handler runs after middleware, so the response status is
		// not set yet when c.Next returns an error. Derive it the way the handler will.
		status := c.Response().StatusCode()
		if err != nil {
			status = fiber.StatusInternalServerError
			var fe *fiber.Error
			if errors.As(err, &fe) {
				status = fe.Code
			}
		}

		// Initialize Entry
		entry := logger.LogEntry{
			Time:      time.Now().Format(time.RFC3339),
			RequestID: requestID,
			Method:    c.Method(),
			Path:      path,
			Status:    status,
			Latency:   duration.String(),
			IP:        c.IP(),
			ServerIP:  logger.LocalServerIP,
			UserAgent: c.Get(fiber.HeaderUserAgent),
			Request:   "",
			Response:  "",
		}

		// Log via the core logger library
		if err != nil {
			entry.Error = err.Error()
			logger.ErrorAsync("HTTP Request Failed", "entry", entry)
		} else {
			logger.InfoAsync("HTTP Request OK", "entry", entry)
		}

		return err
	}
}

// RequestIDMiddleware adds a unique X-Request-ID to each request in Fiber
func RequestIDMiddleware() fiber.Handler {
	return func(c *fiber.Ctx) error {
		// Get request id from header if exists
		requestID := httpkit.RequestID(c.Get(httpkit.RequestIDHeader))

		// Attach to context for use throughout the request lifecycle
		c.Locals("request_id", requestID)
		c.SetUserContext(ctxkey.SetRequestID(c.UserContext(), requestID))

		// Set header in response for client
		c.Set(httpkit.RequestIDHeader, requestID)

		// Continue
		return c.Next()
	}
}
