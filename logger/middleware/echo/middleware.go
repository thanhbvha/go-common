// Package echolog provides request ID and access logging middleware for Echo.
package echolog

import (
	"errors"
	"net/http"
	"time"

	"github.com/labstack/echo/v4"
	"github.com/thanhbvha/go-common/v2/internal/httpkit"
	"github.com/thanhbvha/go-common/v2/logger"
	"github.com/thanhbvha/go-common/v2/utils/ctxkey"
)

// Middleware creates a custom request logging middleware for Echo
func Middleware() echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			path := c.Path()
			// Skip logging for unnecessary paths
			if path == "/favicon.ico" || path == "/healthz" {
				return next(c)
			}

			start := time.Now()

			// Execute next request
			err := next(c)

			duration := time.Since(start)

			// Prefer the ID validated by RequestIDMiddleware; the raw header is untrusted.
			requestID, _ := c.Get("request_id").(string)
			if requestID == "" {
				requestID = c.Request().Header.Get(httpkit.RequestIDHeader)
			}

			// Echo's error handler runs after middleware, so the response status is
			// not set yet when next returns an error. Derive it the way the handler will.
			status := c.Response().Status
			if err != nil && !c.Response().Committed {
				status = http.StatusInternalServerError
				var he *echo.HTTPError
				if errors.As(err, &he) {
					status = he.Code
				}
			}

			// Initialize Entry
			entry := logger.LogEntry{
				Time:      time.Now().Format(time.RFC3339),
				RequestID: requestID,
				Method:    c.Request().Method,
				Path:      path,
				Status:    status,
				Latency:   duration.String(),
				IP:        c.RealIP(),
				ServerIP:  logger.LocalServerIP,
				UserAgent: c.Request().UserAgent(),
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
}

// RequestIDMiddleware adds a unique X-Request-ID to each request in Echo
func RequestIDMiddleware() echo.MiddlewareFunc {
	return func(next echo.HandlerFunc) echo.HandlerFunc {
		return func(c echo.Context) error {
			requestID := httpkit.RequestID(c.Request().Header.Get(httpkit.RequestIDHeader))

			c.Set("request_id", requestID)
			c.SetRequest(c.Request().WithContext(ctxkey.SetRequestID(c.Request().Context(), requestID)))
			c.Response().Header().Set(httpkit.RequestIDHeader, requestID)

			return next(c)
		}
	}
}
