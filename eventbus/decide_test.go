package eventbus

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func TestDecide(t *testing.T) {
	now := time.Date(2026, 11, 12, 10, 0, 0, 0, time.UTC)
	boom := errors.New("boom")
	policy := ConstantBackoff{Delay: 3 * time.Second}

	rows := []struct {
		name         string
		err          error
		attempt      int
		limit        int
		policy       RetryPolicy
		kind         transport.DecisionKind
		reason       string
		errorCode    string
		attempts     int
		retryDelay   time.Duration
		logHandler   bool
		policyFailed bool
		hasCause     bool
		causeIs      error
	}{
		{name: "nil acks", attempt: 1, limit: 3, kind: transport.DecisionAck},
		{name: "nil acks on last attempt", attempt: 3, limit: 3, kind: transport.DecisionAck},
		{name: "skip acks without error log", err: MarkSkip("dup"), attempt: 1, limit: 3, kind: transport.DecisionAck},
		{name: "skip acks on last attempt", err: MarkSkip("dup"), attempt: 3, limit: 3, kind: transport.DecisionAck},
		{name: "permanent dead-letters on first attempt", err: MarkPermanent(boom), attempt: 1, limit: 3,
			kind: transport.DecisionDeadLetter, reason: "permanent_error", errorCode: "permanent_error", attempts: 1, logHandler: true},
		{name: "permanent dead-letters on last attempt", err: MarkPermanent(boom), attempt: 3, limit: 3,
			kind: transport.DecisionDeadLetter, reason: "permanent_error", errorCode: "permanent_error", attempts: 3, logHandler: true},
		{name: "plain error retries with policy delay", err: boom, attempt: 1, limit: 3, policy: policy,
			kind: transport.DecisionRetry, attempts: 1, retryDelay: 3 * time.Second, logHandler: true, hasCause: true, causeIs: boom},
		{name: "plain error one below limit retries", err: boom, attempt: 2, limit: 3, policy: policy,
			kind: transport.DecisionRetry, attempts: 2, retryDelay: 3 * time.Second, logHandler: true, hasCause: true, causeIs: boom},
		{name: "plain error at limit dead-letters", err: boom, attempt: 3, limit: 3, policy: policy,
			kind: transport.DecisionDeadLetter, reason: "max_attempts_exceeded", attempts: 3, logHandler: true, hasCause: true, causeIs: boom},
		{name: "retry-after wins over policy", err: MarkRetryAfter(boom, 7*time.Second), attempt: 1, limit: 3, policy: policy,
			kind: transport.DecisionRetry, attempts: 1, retryDelay: 7 * time.Second, logHandler: true, hasCause: true},
		{name: "retry-after negative delay is clamped", err: MarkRetryAfter(boom, -time.Second), attempt: 1, limit: 3, policy: policy,
			kind: transport.DecisionRetry, attempts: 1, retryDelay: 0, logHandler: true, hasCause: true},
		{name: "retry-after huge delay is capped", err: MarkRetryAfter(boom, 100*24*time.Hour), attempt: 1, limit: 3, policy: policy,
			kind: transport.DecisionRetry, attempts: 1, retryDelay: maxRetryDelay, logHandler: true, hasCause: true},
		{name: "retry-after at limit dead-letters", err: MarkRetryAfter(boom, time.Second), attempt: 3, limit: 3, policy: policy,
			kind: transport.DecisionDeadLetter, reason: "max_attempts_exceeded", attempts: 3, logHandler: true, hasCause: true},
		{name: "policy panic retries immediately with policy cause", err: boom, attempt: 1, limit: 3, policy: panicRetryPolicy{},
			kind: transport.DecisionRetry, attempts: 1, retryDelay: 0, logHandler: true, policyFailed: true, hasCause: true, causeIs: ErrRetryPolicyPanic},
		{name: "deadline exceeded retries", err: context.DeadlineExceeded, attempt: 1, limit: 3, policy: policy,
			kind: transport.DecisionRetry, attempts: 1, retryDelay: 3 * time.Second, logHandler: true, hasCause: true, causeIs: context.DeadlineExceeded},
		{name: "returned after deadline retries with its code", err: errReturnedAfterDeadline, attempt: 1, limit: 3, policy: policy,
			kind: transport.DecisionRetry, attempts: 1, retryDelay: 3 * time.Second, logHandler: true, hasCause: true, causeIs: errReturnedAfterDeadline},
		{name: "limit above attempt retries", err: boom, attempt: 1, limit: 1000, policy: policy,
			kind: transport.DecisionRetry, attempts: 1, retryDelay: 3 * time.Second, logHandler: true, hasCause: true, causeIs: boom},
	}

	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			plan := decide(row.err, row.attempt, row.limit, row.policy, now)
			d := plan.decision
			if d.Kind != row.kind {
				t.Fatalf("kind = %v, want %v", d.Kind, row.kind)
			}
			if d.Reason != row.reason {
				t.Fatalf("reason = %q, want %q", d.Reason, row.reason)
			}
			if row.errorCode != "" && d.ErrorCode != row.errorCode {
				t.Fatalf("error code = %q, want %q", d.ErrorCode, row.errorCode)
			}
			if d.Attempts != row.attempts {
				t.Fatalf("attempts = %d, want %d", d.Attempts, row.attempts)
			}
			if plan.logHandlerError != row.logHandler {
				t.Fatalf("logHandlerError = %v, want %v", plan.logHandlerError, row.logHandler)
			}
			if (plan.retryPolicyErr != nil) != row.policyFailed {
				t.Fatalf("retryPolicyErr = %v, want failure=%v", plan.retryPolicyErr, row.policyFailed)
			}
			if (d.Cause != nil) != row.hasCause {
				t.Fatalf("cause = %v, want present=%v", d.Cause, row.hasCause)
			}
			if row.causeIs != nil && !errors.Is(d.Cause, row.causeIs) {
				t.Fatalf("cause = %v, want errors.Is %v", d.Cause, row.causeIs)
			}
			if d.Kind == transport.DecisionRetry {
				if want := now.Add(row.retryDelay); !d.RetryAt.Equal(want) {
					t.Fatalf("RetryAt = %v, want %v", d.RetryAt, want)
				}
				if d.ErrorCode == "" {
					t.Fatal("retry decision lost its error code")
				}
				if d.Next.ID != "" || len(d.Next.Payload) != 0 {
					t.Fatal("decide must not fill Next; prepareRetry does")
				}
			} else if !d.RetryAt.IsZero() {
				t.Fatalf("non-retry decision carries RetryAt %v", d.RetryAt)
			}
			if d.Kind == transport.DecisionDeadLetter && !d.FailedAt.Equal(now) {
				t.Fatalf("FailedAt = %v, want %v", d.FailedAt, now)
			}
		})
	}
}

func TestDecideRetryPolicySeesCurrentAttempt(t *testing.T) {
	var seen []int
	policy := recordingPolicy(func(attempt int) time.Duration {
		seen = append(seen, attempt)
		return time.Second
	})
	decide(errors.New("boom"), 2, 5, policy, time.Now())
	if len(seen) != 1 || seen[0] != 2 {
		t.Fatalf("policy attempts = %v, want [2]", seen)
	}
	seen = nil
	decide(MarkRetryAfter(errors.New("boom"), time.Second), 2, 5, policy, time.Now())
	decide(MarkPermanent(errors.New("boom")), 2, 5, policy, time.Now())
	decide(errors.New("boom"), 5, 5, policy, time.Now())
	if len(seen) != 0 {
		t.Fatalf("policy must not be consulted for retry-after, permanent or last attempt, saw %v", seen)
	}
}

type recordingPolicy func(int) time.Duration

func (p recordingPolicy) NextBackoff(attempt int) time.Duration { return p(attempt) }
