// Package recoveryhttp contains framework-neutral HTTP policy shared by the
// standard net/http, Fiber, Gin, and Echo panic-recovery adapters.
package recoveryhttp

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/thanhbvha/go-common/v2/logger"
	panicrecovery "github.com/thanhbvha/go-common/v2/recovery"
	"github.com/thanhbvha/go-common/v2/telemetry"
	"github.com/thanhbvha/go-common/v2/utils/ctxkey"
	"github.com/thanhbvha/go-common/v2/web/response"
	"github.com/thanhbvha/go-common/v2/xerrors"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

const (
	StatusCode = http.StatusInternalServerError
	ErrorCode  = "INTERNAL_ERROR"
	Message    = "An unexpected internal error occurred"
)

// Response is the public JSON body returned after recovering a panic. It never
// includes the panic value, stack, file, or line.
type Response = response.ErrorResponse

// NewResponse creates the safe public response for a recovered panic.
func NewResponse(requestID string) Response {
	return response.NewHTTPError(StatusCode, ErrorCode, Message, requestID)
}

// Log writes a recovered panic synchronously. The request context is reduced to
// context.Context before logging so framework contexts are never retained.
func Log(ctx context.Context, requestID string, report panicrecovery.Report) {
	ctx = withRequestID(ctx, requestID)
	logger.ErrorWithContext(ctx, "panic recovered",
		slog.String("panic_type", report.Type),
		slog.String("panic_message", report.Message),
		slog.String("file", report.Origin.File),
		slog.Int("line", report.Origin.Line),
		slog.String("function", report.Origin.Function),
		slog.Any("stack", report.Stack),
	)
}

// LogServerError logs the real cause of an error that clients only see masked
// as a 5xx. Statuses below 500 are expected client errors and are not logged.
func LogServerError(ctx context.Context, requestID string, status int, err error) {
	if status < http.StatusInternalServerError || err == nil {
		return
	}
	logger.ErrorWithContext(withRequestID(ctx, requestID), "request failed",
		slog.Int("status", status),
		slog.String("code", xerrors.GetCode(err)),
		slog.Any("error", err),
		slog.String("stack", xerrors.StackTraceString(err)),
	)
}

// RecordSpanError marks the span failed. For an xerrors error it adds the
// application code ("error.code"), which is a fixed identifier, never the raw
// message, so traces stay free of internal detail.
func RecordSpanError(span trace.Span, err error, fallback string) {
	var custom *xerrors.CustomError
	if errors.As(err, &custom) && custom != nil {
		telemetry.SetAttributes(span, attribute.String("error.code", custom.Code))
	}
	telemetry.RecordError(span, errors.New(fallback))
}

func withRequestID(ctx context.Context, requestID string) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	if requestID != "" {
		ctx = ctxkey.SetRequestID(ctx, requestID)
	}
	return ctx
}
