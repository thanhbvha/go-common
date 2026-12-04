package foundation

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestPanicErrorMessageIsBounded(t *testing.T) {
	huge := strings.Repeat("private-row ", 10_000)
	err := call(func(context.Context) error { panic(huge) }, context.Background())
	var panicErr *PanicError
	if !errors.As(err, &panicErr) || panicErr.Value != huge || len(panicErr.Stack) == 0 {
		t.Fatalf("value and stack must be retained: %T", err)
	}
	if msg := err.Error(); len(msg) > 5*1024 || !strings.HasSuffix(msg, "[truncated]") {
		t.Fatalf("panic message not bounded: %d bytes", len(msg))
	}
	if msg := (&PanicError{Value: huge}).Error(); len(msg) > 5*1024 {
		t.Fatalf("externally constructed PanicError not bounded: %d bytes", len(msg))
	}
}
