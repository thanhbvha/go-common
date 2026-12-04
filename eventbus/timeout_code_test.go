package eventbus

import (
	"context"
	"testing"
)

func TestSafeErrorCodeReturnedAfterDeadline(t *testing.T) {
	if got := safeErrorCode(errReturnedAfterDeadline); got != "handler_returned_after_deadline" {
		t.Fatalf("code = %q", got)
	}
	if got := safeErrorCode(context.DeadlineExceeded); got != "deadline_exceeded" {
		t.Fatalf("code = %q", got)
	}
}
