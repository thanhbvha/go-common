package interceptors

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/thanhbvha/go-common/v2/xerrors"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestErrorMapping(t *testing.T) {
	for _, tc := range []struct {
		http int
		code codes.Code
	}{
		{200, codes.Internal}, {201, codes.Internal}, {400, codes.InvalidArgument},
		{401, codes.Unauthenticated}, {403, codes.PermissionDenied}, {404, codes.NotFound},
		{408, codes.DeadlineExceeded}, {409, codes.AlreadyExists}, {413, codes.ResourceExhausted},
		{422, codes.InvalidArgument}, {429, codes.ResourceExhausted}, {500, codes.Internal},
		{501, codes.Unimplemented}, {503, codes.Unavailable}, {504, codes.DeadlineExceeded},
		{410, codes.NotFound}, {412, codes.FailedPrecondition}, {415, codes.InvalidArgument},
		{499, codes.Canceled}, {502, codes.Unavailable},
	} {
		t.Run(fmt.Sprint(tc.http), func(t *testing.T) {
			err := toStatus(fmt.Errorf("wrapped: %w", xerrors.Wrap(errors.New("private cause"), "CODE", "public message", tc.http)))
			if status.Code(err) != tc.code {
				t.Fatalf("got %v", err)
			}
			want := "public message"
			if tc.http >= 500 || tc.code == codes.Internal {
				want = "Internal server error"
			}
			if status.Convert(err).Message() != want {
				t.Fatalf("message: %v", err)
			}
		})
	}
	if toStatus(nil) != nil {
		t.Fatal("nil error changed")
	}
	for _, tc := range []struct {
		err  error
		code codes.Code
	}{{context.Canceled, codes.Canceled}, {context.DeadlineExceeded, codes.DeadlineExceeded}, {errors.New("private"), codes.Internal}} {
		if got := status.Code(toStatus(fmt.Errorf("wrapped: %w", tc.err))); got != tc.code {
			t.Fatalf("got %v want %v", got, tc.code)
		}
	}
	st, err := status.New(codes.InvalidArgument, "public validation error").WithDetails(&errdetails.BadRequest{FieldViolations: []*errdetails.BadRequest_FieldViolation{{Field: "name", Description: "required"}}})
	if err != nil {
		t.Fatal(err)
	}
	original := st.Err()
	if toStatus(original) != original {
		t.Fatal("explicit status/details were replaced")
	}
	if len(status.Convert(toStatus(original)).Details()) != 1 {
		t.Fatal("status details lost")
	}
	// A wrapped client status must not leak the wrapping text.
	wrapped := fmt.Errorf("load user 42 from db: %w", status.Error(codes.NotFound, "user not found"))
	if got := status.Convert(toStatus(wrapped)); got.Code() != codes.NotFound || got.Message() != "user not found" {
		t.Fatalf("wrapped status leaked: %v %q", got.Code(), got.Message())
	}
	// CustomError.Code travels as ErrorInfo for 4xx only.
	got := status.Convert(toStatus(xerrors.New("USER_NOT_FOUND", "no such user", 404)))
	info, _ := got.Details()[0].(*errdetails.ErrorInfo)
	if got.Code() != codes.NotFound || info == nil || info.Reason != "USER_NOT_FOUND" {
		t.Fatalf("error code not exposed: %v", got)
	}
	if d := status.Convert(toStatus(xerrors.New("DB_DOWN", "private", 503))).Details(); len(d) != 0 {
		t.Fatal("5xx code exposed")
	}
	// An unmapped status wrapping a context error is a cancellation, not a fault.
	if c := status.Code(toStatus(xerrors.Wrap(context.Canceled, "X", "m", 500))); c != codes.Canceled {
		t.Fatalf("got %v", c)
	}
	for _, tc := range []struct {
		code    codes.Code
		message string
	}{
		{codes.Internal, "Internal server error"},
		{codes.Unknown, "Internal server error"},
		{codes.DataLoss, "Internal server error"},
		{codes.Unavailable, "Service unavailable"},
		{codes.Unimplemented, "Operation not implemented"},
		{codes.DeadlineExceeded, "Request deadline exceeded"},
		{codes.Canceled, "Request canceled"},
	} {
		t.Run("masked_"+tc.code.String(), func(t *testing.T) {
			private, detailErr := status.New(tc.code, "secret backend cause").WithDetails(&errdetails.DebugInfo{Detail: "secret stack"})
			if detailErr != nil {
				t.Fatal(detailErr)
			}
			got := status.Convert(toStatus(private.Err()))
			if got.Code() != tc.code || got.Message() != tc.message {
				t.Fatalf("got %v %q", got.Code(), got.Message())
			}
			if len(got.Details()) != 0 {
				t.Fatal("private server status details escaped")
			}
		})
	}
}
