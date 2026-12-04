package recoveryhttp

import (
	"context"
	"errors"
	"testing"

	"github.com/thanhbvha/go-common/v2/xerrors"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestRecordSpanErrorAddsCodeNotMessage(t *testing.T) {
	tests := []struct {
		name     string
		err      error
		wantCode string
	}{
		{"xerrors", xerrors.Wrap(errors.New("password=secret"), "DB_DOWN", "db down", 503), "DB_DOWN"},
		{"plain error", errors.New("password=secret"), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			recorder := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
			_, span := provider.Tracer("test").Start(context.Background(), "op")

			RecordSpanError(span, tt.err, "HTTP request failed")
			span.End()

			ended := recorder.Ended()[0]
			if got := ended.Status().Description; got != "HTTP request failed" {
				t.Fatalf("status description = %q", got)
			}
			code := ""
			for _, attr := range ended.Attributes() {
				if attr.Key == "error.code" {
					code = attr.Value.AsString()
				}
			}
			if code != tt.wantCode {
				t.Fatalf("error.code = %q, want %q", code, tt.wantCode)
			}
		})
	}
}
