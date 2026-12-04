// Package ginlog provides request ID and access logging middleware for Gin.
package ginlog

import (
	"time"

	"github.com/gin-gonic/gin"
	"github.com/thanhbvha/go-common/v2/internal/httpkit"
	"github.com/thanhbvha/go-common/v2/logger"
	"github.com/thanhbvha/go-common/v2/utils/ctxkey"
)

// Middleware creates a custom request logging middleware for Gin
func Middleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		path := c.Request.URL.Path
		// Skip logging for unnecessary paths
		if path == "/favicon.ico" || path == "/healthz" {
			c.Next()
			return
		}

		start := time.Now()

		// Execute next request
		c.Next()

		duration := time.Since(start)

		// Prefer the ID validated by RequestIDMiddleware; the raw header is untrusted.
		requestID := c.GetString("request_id")
		if requestID == "" {
			requestID = c.GetHeader(httpkit.RequestIDHeader)
		}

		// Initialize Entry
		entry := logger.LogEntry{
			Time:      time.Now().Format(time.RFC3339),
			RequestID: requestID,
			Method:    c.Request.Method,
			Path:      path,
			Status:    c.Writer.Status(),
			Latency:   duration.String(),
			IP:        c.ClientIP(),
			ServerIP:  logger.LocalServerIP,
			UserAgent: c.Request.UserAgent(),
			Request:   "",
			Response:  "",
		}

		// Log via the core logger library
		if len(c.Errors) > 0 {
			entry.Error = c.Errors.String()
			logger.ErrorAsync("HTTP Request Failed", "entry", entry)
		} else {
			logger.InfoAsync("HTTP Request OK", "entry", entry)
		}
	}
}

// RequestIDMiddleware adds a unique X-Request-ID to each request in Gin
func RequestIDMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		requestID := httpkit.RequestID(c.GetHeader(httpkit.RequestIDHeader))

		c.Set("request_id", requestID)
		c.Request = c.Request.WithContext(ctxkey.SetRequestID(c.Request.Context(), requestID))
		c.Writer.Header().Set(httpkit.RequestIDHeader, requestID)

		c.Next()
	}
}
