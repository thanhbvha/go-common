package interceptors

import (
	"context"
	"errors"

	"github.com/thanhbvha/go-common/v2/xerrors"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// UnaryServerErrorHandler maps application errors and hides unclassified failures.
func UnaryServerErrorHandler() grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		resp, err := handler(ctx, req)
		return resp, toStatus(err)
	}
}

// StreamServerErrorHandler applies the same error policy to streaming RPCs.
func StreamServerErrorHandler() grpc.StreamServerInterceptor {
	return func(srv any, stream grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		return toStatus(handler(srv, stream))
	}
}

func toStatus(err error) error {
	if err == nil {
		return nil
	}
	var custom *xerrors.CustomError
	// An unmapped HTTP status (Internal) that wraps a context error is a
	// cancellation/deadline, not a server fault: let the context cases below decide.
	if errors.As(err, &custom) && !(httpToGRPCCode(custom.HTTPStatus) == codes.Internal && isContextErr(err)) {
		code := httpToGRPCCode(custom.HTTPStatus)
		if custom.HTTPStatus >= 500 || code == codes.Internal {
			return status.Error(code, "Internal server error")
		}
		st := status.New(code, custom.Message)
		if custom.Code != "" {
			// The code is as public as the message; clients branch on it instead of parsing text.
			if withInfo, detailErr := st.WithDetails(&errdetails.ErrorInfo{Reason: custom.Code}); detailErr == nil {
				st = withInfo
			}
		}
		return st.Err()
	}
	if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, "Request canceled")
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, "Request deadline exceeded")
	}
	// Explicit client-status errors remain public contracts. Server/transport
	// statuses are rebuilt so their message and details cannot expose causes.
	if grpcStatus, ok := status.FromError(err); ok {
		switch grpcStatus.Code() {
		case codes.Internal, codes.Unknown, codes.DataLoss:
			return status.Error(grpcStatus.Code(), "Internal server error")
		case codes.Unavailable:
			return status.Error(grpcStatus.Code(), "Service unavailable")
		case codes.Unimplemented:
			return status.Error(grpcStatus.Code(), "Operation not implemented")
		case codes.DeadlineExceeded:
			return status.Error(grpcStatus.Code(), "Request deadline exceeded")
		case codes.Canceled:
			return status.Error(grpcStatus.Code(), "Request canceled")
		default:
			// FromError sets Message to the whole wrapped chain's text; rebuild from
			// the innermost status so wrapping context ("load user 42: ...") stays private.
			var carrier interface{ GRPCStatus() *status.Status }
			if _, direct := err.(interface{ GRPCStatus() *status.Status }); !direct && errors.As(err, &carrier) {
				return carrier.GRPCStatus().Err()
			}
			return err
		}
	}
	return status.Error(codes.Internal, "Internal server error")
}

func isContextErr(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded)
}

func httpToGRPCCode(httpStatus int) codes.Code {
	switch httpStatus {
	case 400, 415, 422:
		return codes.InvalidArgument
	case 401:
		return codes.Unauthenticated
	case 403:
		return codes.PermissionDenied
	case 404, 410:
		return codes.NotFound
	case 408, 504:
		return codes.DeadlineExceeded
	case 409:
		return codes.AlreadyExists
	case 412:
		return codes.FailedPrecondition
	case 413, 429:
		return codes.ResourceExhausted
	case 499:
		return codes.Canceled
	case 501:
		return codes.Unimplemented
	case 502, 503:
		return codes.Unavailable
	default:
		return codes.Internal
	}
}
