package interceptors

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/thanhbvha/go-common/v2/logger"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

type secretPanic struct{ Value string }

// ctxStream is the smallest ServerStream the recovery interceptor can call.
type ctxStream struct{ ctx context.Context }

func (s ctxStream) Context() context.Context   { return s.ctx }
func (ctxStream) SetHeader(metadata.MD) error  { return nil }
func (ctxStream) SendHeader(metadata.MD) error { return nil }
func (ctxStream) SetTrailer(metadata.MD)       {}
func (ctxStream) SendMsg(any) error            { return nil }
func (ctxStream) RecvMsg(any) error            { return nil }

func TestRecoveryLogsPanicTypeNotValue(t *testing.T) {
	var buf bytes.Buffer
	previous := logger.Default()
	logger.SetDefault(logger.New(logger.Options{Writer: &buf, Level: slog.LevelDebug, TextFormat: true}))
	t.Cleanup(func() { logger.SetDefault(previous) })

	for name, value := range map[string]any{
		"string": "secret-string-value",
		"error":  errors.New("secret-error-value"),
		"struct": secretPanic{Value: "secret-struct-value"},
		"nil":    nil, // Go 1.21+ turns panic(nil) into *runtime.PanicNilError
	} {
		buf.Reset()
		unary := UnaryServerRecovery()
		_, err := unary(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/app.Svc/Do"},
			func(context.Context, any) (any, error) { panic(value) })
		if status.Code(err) != codes.Internal {
			t.Fatalf("%s: unary %v", name, err)
		}
		if strings.Contains(buf.String(), "secret-") {
			t.Fatalf("%s: panic value logged: %s", name, buf.String())
		}
		if !strings.Contains(buf.String(), "panic_type=") {
			t.Fatalf("%s: panic type missing: %s", name, buf.String())
		}
	}

	buf.Reset()
	err := StreamServerRecovery()(nil, ctxStream{context.Background()}, &grpc.StreamServerInfo{FullMethod: "/app.Svc/Watch"},
		func(any, grpc.ServerStream) error { panic(secretPanic{Value: "secret-struct-value"}) })
	if status.Code(err) != codes.Internal {
		t.Fatalf("stream: %v", err)
	}
	if strings.Contains(buf.String(), "secret-") || !strings.Contains(buf.String(), "panic_type=interceptors.secretPanic") {
		t.Fatalf("stream panic type missing: %s", buf.String())
	}
}
