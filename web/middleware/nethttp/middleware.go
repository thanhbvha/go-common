// Package nethttpmw provides panic recovery and OpenTelemetry middleware for
// the standard library's net/http package.
package nethttpmw

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/thanhbvha/go-common/v2/internal/httpkit"
	panicrecovery "github.com/thanhbvha/go-common/v2/recovery"
	"github.com/thanhbvha/go-common/v2/telemetry"
	"github.com/thanhbvha/go-common/v2/utils/ctxkey"
	"github.com/thanhbvha/go-common/v2/web/middleware/internal/recoveryhttp"
	"go.opentelemetry.io/otel/attribute"
)

// Recover prevents handler panics from crashing the server, logs a structured
// report, and writes a safe JSON response if the response is not committed.
// http.ErrAbortHandler passes through unlogged. A panic after the response is
// committed is logged, then re-panics with http.ErrAbortHandler so the server
// drops the connection instead of ending the truncated body cleanly.
func Recover(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writer := httpkit.NewResponseWriter(w)
		defer panicrecovery.Catch(func(report panicrecovery.Report) {
			// ErrAbortHandler is the sanctioned way to abort a response (e.g. ReverseProxy);
			// net/http drops the connection quietly, so pass it through unlogged.
			if errors.Is(report.Cause, http.ErrAbortHandler) {
				panic(http.ErrAbortHandler)
			}
			requestID, _ := ctxkey.GetRequestID(r.Context())
			recoveryhttp.Log(r.Context(), requestID, report)
			if writer.Committed() {
				// A 500 can't be sent now; abort the connection so the client sees a
				// truncated body instead of a cleanly terminated one.
				panic(http.ErrAbortHandler)
			}
			payload := recoveryhttp.NewResponse(requestID)
			writer.Header().Set("Content-Type", "application/json; charset=utf-8")
			writer.WriteHeader(recoveryhttp.StatusCode)
			_ = json.NewEncoder(writer).Encode(payload)
		})
		next.ServeHTTP(writer, r)
	})
}

// Telemetry creates an OpenTelemetry server span for each incoming request.
// It extracts any upstream trace context before starting the span.
func Telemetry(operationName string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			parentCtx := telemetry.ExtractHTTPHeaders(r.Context(), r.Header)
			ctx, span := telemetry.StartServerSpan(parentCtx, operationName)

			// Unsampled spans drop attributes; skip building them.
			if span.IsRecording() {
				attrs := []attribute.KeyValue{
					attribute.String("http.method", r.Method),
				}
				if requestID, ok := ctxkey.GetRequestID(ctx); ok {
					attrs = append(attrs, attribute.String("http.request_id", requestID))
				}
				telemetry.SetAttributes(span, attrs...)
			}

			writer := httpkit.NewResponseWriter(w)
			completed := false
			defer func() {
				if !completed {
					telemetry.SetAttributes(span, attribute.Int("http.status_code", http.StatusInternalServerError))
					telemetry.RecordError(span, errors.New("panic in HTTP handler"))
				}
				span.End()
			}()
			request := r.WithContext(ctx)
			next.ServeHTTP(writer, request)
			if request.Pattern != "" {
				span.SetName(operationName + " " + request.Pattern)
				span.SetAttributes(attribute.String("http.route", request.Pattern))
			}
			completed = true
			statusCode := writer.StatusCode()
			telemetry.SetAttributes(span, attribute.Int("http.status_code", statusCode))
			if statusCode >= http.StatusInternalServerError {
				telemetry.RecordError(span, errors.New(http.StatusText(statusCode)))
			}
		})
	}
}
