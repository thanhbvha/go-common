package interceptors

import (
	"context"
	"strings"
	"time"

	"github.com/thanhbvha/go-common/v2/logger"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// UnaryServerLogger logs method, latency and status without payloads or error text.
func UnaryServerLogger() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		start := time.Now()
		resp, err = handler(ctx, req)
		logRPC(ctx, info.FullMethod, start, err)
		return resp, err
	}
}

// StreamServerLogger logs the total stream lifetime without message contents.
func StreamServerLogger() grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		start := time.Now()
		err := handler(srv, stream)
		logRPC(stream.Context(), info.FullMethod, start, err)
		return err
	}
}

func logRPC(ctx context.Context, method string, start time.Time, err error) {
	code := status.Code(toStatus(err))
	fields := []any{"method", method, "latency", time.Since(start).String(), "status_code", code.String()}
	switch {
	case strings.HasPrefix(method, healthPrefix):
		// Probes run every few seconds per pod; keep them out of normal log volume.
		logger.DebugWithContext(ctx, "gRPC Health Probe", fields...)
	case err == nil:
		logger.InfoWithContext(ctx, "gRPC Request OK", fields...)
	case isServerFault(code):
		logger.ErrorWithContext(ctx, "gRPC Request Failed", fields...)
	default:
		// Client mistakes and cancellations are expected traffic, not alerts.
		logger.WarnWithContext(ctx, "gRPC Request Rejected", fields...)
	}
}

const healthPrefix = "/grpc.health.v1.Health/"

func isServerFault(code codes.Code) bool {
	switch code {
	case codes.Internal, codes.Unknown, codes.DataLoss, codes.Unavailable:
		return true
	}
	return false
}
