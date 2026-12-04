package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// Settlement decision table. Each row drives
// processDelivery with one input and pins the single terminal decision the
// engine requests, or that it requests none. Cases already pinned elsewhere are
// not repeated: handler results returned after ProcessTimeout
// (timeout_outcome_test.go), lost lease and heartbeat panic (lease_test.go),
// settlement failure and panic (settlement_test.go), graceful drain
// (drain_test.go).

const (
	tableRetryDelay      = 90 * time.Second
	tableRetryAfterDelay = 7 * time.Minute
)

type panickingRetryPolicy struct{}

func (panickingRetryPolicy) NextBackoff(int) time.Duration { panic("retry policy") }

func settlementPayload(t *testing.T, attempt, maxAttempts int) []byte {
	t.Helper()
	_, env, err := NewCodec(nil).EncodeTopology(TaskTopology, "task", map[string]int{"n": 1}, maxAttempts)
	if err != nil {
		t.Fatal(err)
	}
	env.Attempt = attempt
	data, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func TestSettlementDecisionTable(t *testing.T) {
	type row struct {
		name        string
		attempt     int // envelope attempt (default 1)
		maxAttempts int // envelope max_attempts (default 3)
		limit       int // processDelivery maxAttempts override (0 = none)
		retryPolicy RetryPolicy
		payload     func([]byte) []byte
		maxBytes    int // cfg.MaxPayloadBytes override (0 = default)
		handler     func(context.Context) error

		wantKind    transport.DecisionKind // 0 = no settlement
		wantReason  string                 // DLQ only
		wantCode    string                 // empty = not asserted
		wantHandled int
		wantNext    int           // retry only: attempt in the republished envelope
		wantDelay   time.Duration // retry only: RetryAt - now
	}

	errPlain := errors.New("boom")
	rows := []row{
		{name: "nil acks", handler: func(context.Context) error { return nil },
			wantKind: transport.DecisionAck, wantHandled: 1},
		{name: "skip acks", handler: func(context.Context) error { return MarkSkip("not needed") },
			wantKind: transport.DecisionAck, wantHandled: 1},
		{name: "skip on last attempt still acks", attempt: 3,
			handler:  func(context.Context) error { return MarkSkip("not needed") },
			wantKind: transport.DecisionAck, wantHandled: 1},
		{name: "permanent goes to DLQ", handler: func(context.Context) error { return MarkPermanent(errPlain) },
			wantKind: transport.DecisionDeadLetter, wantReason: "permanent_error", wantCode: "permanent_error", wantHandled: 1},
		{name: "permanent on last attempt keeps permanent_error", attempt: 3,
			handler:  func(context.Context) error { return MarkPermanent(errPlain) },
			wantKind: transport.DecisionDeadLetter, wantReason: "permanent_error", wantCode: "permanent_error", wantHandled: 1},
		{name: "retry-after retries with handler delay",
			handler:  func(context.Context) error { return MarkRetryAfter(errPlain, tableRetryAfterDelay) },
			wantKind: transport.DecisionRetry, wantCode: "handler_error", wantHandled: 1, wantNext: 2, wantDelay: tableRetryAfterDelay},
		{name: "retry-after on last attempt goes to DLQ", attempt: 3,
			handler:  func(context.Context) error { return MarkRetryAfter(errPlain, tableRetryAfterDelay) },
			wantKind: transport.DecisionDeadLetter, wantReason: "max_attempts_exceeded", wantCode: "handler_error", wantHandled: 1},
		{name: "plain error retries with policy delay",
			handler:  func(context.Context) error { return errPlain },
			wantKind: transport.DecisionRetry, wantCode: "handler_error", wantHandled: 1, wantNext: 2, wantDelay: tableRetryDelay},
		{name: "plain error on last attempt goes to DLQ", attempt: 3,
			handler:  func(context.Context) error { return errPlain },
			wantKind: transport.DecisionDeadLetter, wantReason: "max_attempts_exceeded", wantCode: "handler_error", wantHandled: 1},
		{name: "limit override exhausts earlier than envelope", attempt: 2, maxAttempts: 5, limit: 2,
			handler:  func(context.Context) error { return errPlain },
			wantKind: transport.DecisionDeadLetter, wantReason: "max_attempts_exceeded", wantCode: "handler_error", wantHandled: 1},
		{name: "context canceled error retries", handler: func(context.Context) error { return context.Canceled },
			wantKind: transport.DecisionRetry, wantCode: "context_canceled", wantHandled: 1, wantNext: 2, wantDelay: tableRetryDelay},
		{name: "panic retries", handler: func(context.Context) error { panic("synthetic") },
			wantKind: transport.DecisionRetry, wantCode: "handler_panic", wantHandled: 1, wantNext: 2, wantDelay: tableRetryDelay},
		{name: "panic on last attempt goes to DLQ", attempt: 3,
			handler:  func(context.Context) error { panic("synthetic") },
			wantKind: transport.DecisionDeadLetter, wantReason: "max_attempts_exceeded", wantCode: "handler_panic", wantHandled: 1},
		{name: "panicking retry policy retries immediately", retryPolicy: panickingRetryPolicy{},
			handler:  func(context.Context) error { return errPlain },
			wantKind: transport.DecisionRetry, wantCode: "retry_policy_panic", wantHandled: 1, wantNext: 2, wantDelay: 0},
		{name: "exhausted envelope is poison and skips handler", attempt: 4,
			handler:  func(context.Context) error { return nil },
			wantKind: transport.DecisionDeadLetter, wantReason: "poison_message", wantCode: "poison_message", wantHandled: 0},
		{name: "undecodable payload goes to DLQ without handler",
			payload:  func([]byte) []byte { return []byte("{") },
			handler:  func(context.Context) error { return nil },
			wantKind: transport.DecisionDeadLetter, wantReason: "decode_error", wantCode: "decode_error", wantHandled: 0},
		{name: "wrong topology type goes to DLQ without handler",
			payload: func(b []byte) []byte {
				var env Envelope
				if err := json.Unmarshal(b, &env); err != nil {
					t.Fatal(err)
				}
				env.Type = "other"
				out, err := json.Marshal(env)
				if err != nil {
					t.Fatal(err)
				}
				return out
			},
			handler:  func(context.Context) error { return nil },
			wantKind: transport.DecisionDeadLetter, wantReason: "topology_type_mismatch", wantCode: "topology_type_mismatch", wantHandled: 0},
		{name: "oversized envelope goes to DLQ before decode", maxBytes: 10,
			handler:  func(context.Context) error { return nil },
			wantKind: transport.DecisionDeadLetter, wantReason: "payload_too_large", wantCode: "payload_too_large", wantHandled: 0},
	}

	for _, tt := range rows {
		t.Run(tt.name, func(t *testing.T) {
			attempt, maxAttempts := tt.attempt, tt.maxAttempts
			if attempt == 0 {
				attempt = 1
			}
			if maxAttempts == 0 {
				maxAttempts = 3
			}
			cfg := DefaultConfig()
			cfg.RetryPolicy = ConstantBackoff{Delay: tableRetryDelay}
			if tt.retryPolicy != nil {
				cfg.RetryPolicy = tt.retryPolicy
			}
			if tt.maxBytes > 0 {
				cfg.MaxPayloadBytes = tt.maxBytes
			}
			e := newEngine(cfg, nil, NewCodec(nil))
			defer e.cancel()
			defer e.workerCancel()

			payload := settlementPayload(t, attempt, maxAttempts)
			if tt.payload != nil {
				payload = tt.payload(payload)
			}
			d := &metadataDelivery{message: transport.Message{ID: "m", Type: "task", Payload: payload}}

			handled := 0
			before := time.Now()
			e.processDelivery(TaskTopology, "task", "", func(ctx context.Context, _ Job) error {
				handled++
				return tt.handler(ctx)
			}, d, tt.limit)
			after := time.Now()

			if handled != tt.wantHandled {
				t.Fatalf("handler calls = %d, want %d", handled, tt.wantHandled)
			}
			got := d.decision
			if got.Kind != tt.wantKind {
				t.Fatalf("decision = %s, want %s", got.Kind, tt.wantKind)
			}
			if tt.wantKind == transport.DecisionDeadLetter && got.Reason != tt.wantReason {
				t.Fatalf("DLQ reason = %q, want %q", got.Reason, tt.wantReason)
			}
			if tt.wantCode != "" && got.ErrorCode != tt.wantCode {
				t.Fatalf("error code = %q, want %q", got.ErrorCode, tt.wantCode)
			}
			if tt.wantKind != transport.DecisionRetry {
				return
			}
			next, err := e.codec.Decode(got.Next.Payload)
			if err != nil {
				t.Fatalf("republished envelope does not decode: %v", err)
			}
			if next.Attempt != tt.wantNext {
				t.Fatalf("republished attempt = %d, want %d", next.Attempt, tt.wantNext)
			}
			if got.RetryAt.Before(before.Add(tt.wantDelay)) || got.RetryAt.After(after.Add(tt.wantDelay)) {
				t.Fatalf("RetryAt = %v, want now+%v (between %v and %v)", got.RetryAt, tt.wantDelay,
					before.Add(tt.wantDelay), after.Add(tt.wantDelay))
			}
		})
	}
}

// Forced shutdown cancels workerCtx. Whatever the handler returns afterwards,
// the source must stay unsettled so the broker redelivers it.
func TestSettlementNotRequestedAfterWorkerCancellation(t *testing.T) {
	for _, tt := range []struct {
		name   string
		result error
	}{
		{"handler returns nil", nil},
		{"handler returns error", errors.New("boom")},
		{"handler returns permanent", MarkPermanent(errors.New("boom"))},
		{"handler returns skip", MarkSkip("x")},
	} {
		t.Run(tt.name, func(t *testing.T) {
			e := newEngine(DefaultConfig(), nil, NewCodec(nil))
			defer e.cancel()
			defer e.workerCancel()
			d := &metadataDelivery{message: transport.Message{ID: "m", Type: "task", Payload: settlementPayload(t, 1, 3)}}
			e.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error {
				e.workerCancel()
				return tt.result
			}, d, 0)
			if d.decision.Kind != 0 {
				t.Fatalf("settled %s after forced shutdown", d.decision.Kind)
			}
		})
	}

	t.Run("canceled before processing starts", func(t *testing.T) {
		e := newEngine(DefaultConfig(), nil, NewCodec(nil))
		defer e.cancel()
		e.workerCancel()
		d := &metadataDelivery{message: transport.Message{ID: "m", Type: "task", Payload: settlementPayload(t, 1, 3)}}
		called := false
		e.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error { called = true; return nil }, d, 0)
		if called || d.decision.Kind != 0 {
			t.Fatalf("called=%v decision=%s, want neither", called, d.decision.Kind)
		}
	})
}

// A delivery waiting for its concurrency key holds a worker. If shutdown
// aborts that wait, the handler must not run and nothing may be settled.
func TestSettlementNotRequestedWhenKeyWaitIsAborted(t *testing.T) {
	e := newEngine(DefaultConfig(), nil, NewCodec(nil))
	defer e.cancel()
	defer e.workerCancel()

	key := consumerKey{kind: TaskTopology, name: "task"}
	policy := newProcessingPolicy(Topology{Options: map[string]any{"eventbus.concurrency_key_limit": 1}})
	e.policies[key] = policy
	release, err := policy.keys.acquire(context.Background(), "hot")
	if err != nil {
		t.Fatal(err)
	}
	defer release()

	_, env, err := NewCodec(nil).EncodeTopology(TaskTopology, "task", 1, 3, WithConcurrencyKey("hot"))
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	d := &metadataDelivery{message: transport.Message{ID: "m", Type: "task", Payload: payload}}
	called := false
	done := make(chan struct{})
	go func() {
		defer close(done)
		e.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error { called = true; return nil }, d, 0)
	}()

	select {
	case <-done:
		t.Fatal("processDelivery returned while the key was still held")
	case <-time.After(50 * time.Millisecond):
	}
	e.workerCancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("processDelivery did not return after shutdown aborted the key wait")
	}
	if called || d.decision.Kind != 0 {
		t.Fatalf("called=%v decision=%s, want neither", called, d.decision.Kind)
	}
}
