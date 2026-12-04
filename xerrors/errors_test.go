package xerrors_test

import (
	goErrors "errors"
	"strings"
	"testing"

	"github.com/thanhbvha/go-common/v2/xerrors"
)

func TestNewError(t *testing.T) {
	err := xerrors.New("TEST_ERR", "This is a test", 400)

	if xerrors.GetCode(err) != "TEST_ERR" {
		t.Errorf("expected code TEST_ERR, got %s", xerrors.GetCode(err))
	}
	if xerrors.HTTPStatusCode(err) != 400 {
		t.Errorf("expected status 400, got %d", xerrors.HTTPStatusCode(err))
	}
	if err.Error() != "[TEST_ERR] This is a test" {
		t.Errorf("unexpected error format: %s", err.Error())
	}
}

func TestWrapError(t *testing.T) {
	baseErr := goErrors.New("database connection lost")
	wrappedErr := xerrors.Wrap(baseErr, "DB_DOWN", "Service unavailable", 503)

	if xerrors.GetCode(wrappedErr) != "DB_DOWN" {
		t.Errorf("expected code DB_DOWN, got %s", xerrors.GetCode(wrappedErr))
	}
	if xerrors.HTTPStatusCode(wrappedErr) != 503 {
		t.Errorf("expected status 503, got %d", xerrors.HTTPStatusCode(wrappedErr))
	}
	if wrappedErr.Error() != "[DB_DOWN] Service unavailable: database connection lost" {
		t.Errorf("unexpected error format: %s", wrappedErr.Error())
	}

	// Test Unwrap (errors.Is)
	if !xerrors.Is(wrappedErr, baseErr) {
		t.Errorf("expected wrappedErr to be baseErr")
	}
}

func TestHTTPStatusCode(t *testing.T) {
	if xerrors.HTTPStatusCode(nil) != 200 {
		t.Errorf("expected 200 for nil error")
	}

	standardErr := goErrors.New("just a string error")
	if xerrors.HTTPStatusCode(standardErr) != 500 {
		t.Errorf("expected 500 for standard error")
	}
}

func TestIsAndAs(t *testing.T) {
	err := xerrors.ErrNotFound

	if !xerrors.Is(err, xerrors.ErrNotFound) {
		t.Errorf("expected Is to match ErrNotFound")
	}

	var customErr *xerrors.CustomError
	if !xerrors.As(err, &customErr) {
		t.Errorf("expected As to extract CustomError")
	}

	if customErr.Code != "NOT_FOUND" {
		t.Errorf("expected code NOT_FOUND, got %s", customErr.Code)
	}
}

func TestIsMatchesSentinelByCode(t *testing.T) {
	wrapped := xerrors.Wrap(goErrors.New("no rows"), "NOT_FOUND", "user missing", 404)
	if !xerrors.Is(wrapped, xerrors.ErrNotFound) {
		t.Error("expected wrapped NOT_FOUND to match ErrNotFound")
	}
	if xerrors.Is(wrapped, xerrors.ErrConflict) {
		t.Error("different code must not match")
	}
}

func TestWrapWithFieldsKeepsCauseFieldsAndStack(t *testing.T) {
	cause := goErrors.New("no rows")
	err := xerrors.WrapWithFields(cause, "NOT_FOUND", "user missing", 404, map[string]any{"user_id": "7"})

	if !xerrors.Is(err, cause) || xerrors.GetFields(err)["user_id"] != "7" {
		t.Fatalf("cause or fields lost: %v %v", err, xerrors.GetFields(err))
	}
	frames := err.(*xerrors.CustomError).StackTrace()
	if len(frames) == 0 || !strings.HasSuffix(frames[0].Function, "TestWrapWithFieldsKeepsCauseFieldsAndStack") {
		t.Fatalf("stack should start at the caller, got %+v", frames)
	}
	if xerrors.WrapWithFields(nil, "X", "x", 500, nil) != nil {
		t.Error("wrapping nil must return nil")
	}
}

func TestWrapNil(t *testing.T) {
	err := xerrors.Wrap(nil, "CODE", "msg", 500)
	if err != nil {
		t.Errorf("expected nil when wrapping nil, got %v", err)
	}
}
