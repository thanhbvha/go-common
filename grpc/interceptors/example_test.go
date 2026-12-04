package interceptors_test

import (
	"context"
	"errors"
	"fmt"

	"github.com/thanhbvha/go-common/v2/grpc/interceptors"
	"github.com/thanhbvha/go-common/v2/xerrors"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A 4xx xerrors error keeps its message and code; the code travels as ErrorInfo.
func ExampleUnaryServerErrorHandler() {
	handler := func(context.Context, any) (any, error) {
		return nil, xerrors.New("OUT_OF_STOCK", "item is out of stock", 409)
	}
	_, err := interceptors.UnaryServerErrorHandler()(context.Background(), nil, &grpc.UnaryServerInfo{}, handler)
	st := status.Convert(err)
	fmt.Println(st.Code(), st.Message(), st.Details()[0].(*errdetails.ErrorInfo).Reason)
	// Output: AlreadyExists item is out of stock OUT_OF_STOCK
}

// Unclassified errors are hidden: the client never sees the database error text.
func ExampleUnaryServerErrorHandler_masking() {
	handler := func(context.Context, any) (any, error) {
		return nil, errors.New("pq: password authentication failed for user admin")
	}
	_, err := interceptors.UnaryServerErrorHandler()(context.Background(), nil, &grpc.UnaryServerInfo{}, handler)
	fmt.Println(status.Code(err), status.Convert(err).Message())
	// Output: Internal Internal server error
}

// A panic becomes Internal; the value is not returned and not logged, only its type.
func ExampleUnaryServerRecovery() {
	handler := func(context.Context, any) (any, error) { panic("token=abc123") }
	_, err := interceptors.UnaryServerRecovery()(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/app.Svc/Do"}, handler)
	fmt.Println(status.Code(err), status.Convert(err).Message())
	// Output: Internal Internal server error
}

// The client handler is the inverse of the server one, here with a fake invoker.
func ExampleUnaryClientErrorHandler() {
	st, _ := status.New(codes.NotFound, "no such user").WithDetails(&errdetails.ErrorInfo{Reason: "USER_NOT_FOUND"})
	invoker := func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error { return st.Err() }

	err := interceptors.UnaryClientErrorHandler()(context.Background(), "/users.Users/Get", nil, nil, nil, invoker)
	fmt.Println(xerrors.GetCode(err), xerrors.HTTPStatusCode(err), status.Code(err))
	fmt.Println(errors.Is(err, xerrors.New("USER_NOT_FOUND", "", 0)))
	// Output:
	// USER_NOT_FOUND 404 NotFound
	// true
}
