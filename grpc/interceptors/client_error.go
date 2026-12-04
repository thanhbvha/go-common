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

// UnaryClientErrorHandler turns a non-OK gRPC status into *xerrors.CustomError, the
// inverse of the server error handler. Callers then use errors.Is against a
// xerrors code, xerrors.GetCode and xerrors.HTTPStatusCode as for local errors.
// The original status error stays as Cause, so status.Code and status.FromError
// still work. Non-status errors are returned unchanged.
func UnaryClientErrorHandler() grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		return fromStatus(invoker(ctx, method, req, reply, cc, opts...))
	}
}

// StreamClientErrorHandler applies the same mapping to stream creation, SendMsg
// and RecvMsg. io.EOF is not a status and passes through untouched.
func StreamClientErrorHandler() grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		stream, err := streamer(ctx, desc, cc, method, opts...)
		if err != nil {
			return nil, fromStatus(err)
		}
		return mappedStream{stream}, nil
	}
}

type mappedStream struct{ grpc.ClientStream }

func (s mappedStream) SendMsg(m any) error { return fromStatus(s.ClientStream.SendMsg(m)) }
func (s mappedStream) RecvMsg(m any) error { return fromStatus(s.ClientStream.RecvMsg(m)) }
func (s mappedStream) CloseSend() error    { return fromStatus(s.ClientStream.CloseSend()) }

// grpcErrors pairs each gRPC code with the HTTP status and default xerrors code
// used when the server sent no ErrorInfo. The HTTP statuses are the ones the
// server handler maps back to the same code, so a relayed error round-trips.
var grpcErrors = map[codes.Code]struct {
	http int
	code string
}{
	codes.Canceled:           {499, "CANCELED"},
	codes.Unknown:            {500, "UNKNOWN"},
	codes.InvalidArgument:    {400, "INVALID_ARGUMENT"},
	codes.DeadlineExceeded:   {504, "DEADLINE_EXCEEDED"},
	codes.NotFound:           {404, "NOT_FOUND"},
	codes.AlreadyExists:      {409, "ALREADY_EXISTS"},
	codes.PermissionDenied:   {403, "PERMISSION_DENIED"},
	codes.ResourceExhausted:  {429, "RESOURCE_EXHAUSTED"},
	codes.FailedPrecondition: {412, "FAILED_PRECONDITION"},
	codes.Aborted:            {409, "ABORTED"},
	codes.OutOfRange:         {400, "OUT_OF_RANGE"},
	codes.Unimplemented:      {501, "UNIMPLEMENTED"},
	codes.Internal:           {500, "INTERNAL"},
	codes.Unavailable:        {503, "UNAVAILABLE"},
	codes.DataLoss:           {500, "DATA_LOSS"},
	codes.Unauthenticated:    {401, "UNAUTHENTICATED"},
}

func fromStatus(err error) error {
	if err == nil {
		return nil
	}
	var already *xerrors.CustomError
	if errors.As(err, &already) {
		return err
	}
	// Take the innermost status: FromError would set Message to the whole wrapped chain.
	var carrier interface{ GRPCStatus() *status.Status }
	if !errors.As(err, &carrier) {
		return err
	}
	st := carrier.GRPCStatus()
	if st == nil || st.Code() == codes.OK {
		return err
	}
	mapped, known := grpcErrors[st.Code()]
	if !known {
		mapped.http, mapped.code = 500, "UNKNOWN"
	}
	// The server puts CustomError.Code in ErrorInfo.Reason; prefer it over the generic name.
	for _, detail := range st.Details() {
		if info, isInfo := detail.(*errdetails.ErrorInfo); isInfo && info.Reason != "" {
			mapped.code = info.Reason
			break
		}
	}
	return xerrors.Wrap(err, mapped.code, st.Message(), mapped.http)
}
