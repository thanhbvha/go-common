package interceptors

import (
	"context"
	"fmt"
	"runtime/debug"

	"github.com/thanhbvha/go-common/v2/logger"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// UnaryServerRecovery recovers panics on the handler goroutine. Panic values
// are excluded from logs because they can contain credentials or request data.
func UnaryServerRecovery() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				resp = nil
				err = recovered(ctx, info.FullMethod, r)
			}
		}()
		return handler(ctx, req)
	}
}

// StreamServerRecovery protects streaming handlers on the handler goroutine.
func StreamServerRecovery() grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		defer func() {
			if r := recover(); r != nil {
				err = recovered(stream.Context(), info.FullMethod, r)
			}
		}()
		return handler(srv, stream)
	}
}

// recovered logs the panic's Go type (for triage, e.g. *runtime.PanicNilError or
// runtime.boundsError) but never its value.
func recovered(ctx context.Context, method string, panicValue any) error {
	logger.ErrorWithContext(ctx, "gRPC Panic Recovered", "method", method, "panic_type", fmt.Sprintf("%T", panicValue), "stack", string(debug.Stack()))
	return status.Error(codes.Internal, "Internal server error")
}
