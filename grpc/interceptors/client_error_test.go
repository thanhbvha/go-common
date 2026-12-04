package interceptors

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/thanhbvha/go-common/v2/xerrors"
	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestFromStatus(t *testing.T) {
	if fromStatus(nil) != nil {
		t.Fatal("nil changed")
	}
	// Errors that are not statuses pass through as the same value.
	for _, passthrough := range []error{io.EOF, errors.New("local"), context.Canceled} {
		if fromStatus(passthrough) != passthrough {
			t.Fatalf("%v was rewritten", passthrough)
		}
	}
	already := xerrors.New("X", "already mapped", 400)
	if fromStatus(already) != already {
		t.Fatal("CustomError was wrapped again")
	}

	// Every code maps to an HTTP status that the server handler maps back to it
	// (codes without a server counterpart are covered by the table below).
	for code, want := range grpcErrors {
		err := fromStatus(status.Error(code, "message"))
		if got := xerrors.HTTPStatusCode(err); got != want.http {
			t.Errorf("%v: http %d want %d", code, got, want.http)
		}
		if status.Code(err) != code {
			t.Errorf("%v: original status lost, got %v", code, status.Code(err))
		}
		if xerrors.GetCode(err) != want.code {
			t.Errorf("%v: code %q want %q", code, xerrors.GetCode(err), want.code)
		}
		switch code {
		case codes.Aborted, codes.OutOfRange, codes.DataLoss, codes.Unknown:
			// No unique server-side inverse: Aborted/OutOfRange/DataLoss/Unknown all
			// collapse onto another code when relayed, which is acceptable.
		default:
			if back := status.Code(toStatus(err)); back != code {
				t.Errorf("%v does not round-trip through the server handler: %v", code, back)
			}
		}
	}
	if got := fromStatus(status.Error(codes.Code(99), "future code")); xerrors.HTTPStatusCode(got) != 500 || xerrors.GetCode(got) != "UNKNOWN" {
		t.Fatalf("unknown code: %v", got)
	}

	// ErrorInfo.Reason overrides the generic code and wrapping keeps working.
	st, err := status.New(codes.NotFound, "no such user").WithDetails(&errdetails.ErrorInfo{Reason: "USER_NOT_FOUND"})
	if err != nil {
		t.Fatal(err)
	}
	mapped := fromStatus(fmt.Errorf("call: %w", st.Err()))
	if !errors.Is(mapped, xerrors.New("USER_NOT_FOUND", "", 0)) || xerrors.HTTPStatusCode(mapped) != 404 {
		t.Fatalf("reason not used: %v", mapped)
	}
	var custom *xerrors.CustomError
	if !errors.As(mapped, &custom) || custom.Message != "no such user" {
		t.Fatalf("message: %+v", custom)
	}
}
