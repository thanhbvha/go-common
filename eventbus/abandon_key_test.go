package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// The design says an abandoned handler keeps its concurrency key until its
// goroutine really exits, so two executions of one key never overlap. The code
// released the key when runHandler returned at abandonment (found by the chaos
// soak, measured: the second message ran while the first goroutine was still
// running).
func abandonKeyEngine(t *testing.T) *engine {
	t.Helper()
	cfg := DefaultConfig()
	cfg.ProcessTimeout = 30 * time.Millisecond
	cfg.HandlerAbandonGrace = 30 * time.Millisecond
	cfg.MaxAbandonedHandlers = 100
	cfg.RetryPolicy = ConstantBackoff{}
	eng := newEngine(cfg, nil, NewCodec(nil))
	t.Cleanup(eng.cancel)
	t.Cleanup(eng.workerCancel)
	eng.policies[consumerKey{kind: TaskTopology, name: "task"}] = newProcessingPolicy(Topology{Options: map[string]any{"eventbus.concurrency_key_limit": 1}})
	return eng
}

func keyedDelivery(t *testing.T, id, key string) *attemptDelivery {
	t.Helper()
	opts := []JobOption{WithMessageID(id)}
	if key != "" {
		opts = append(opts, WithConcurrencyKey(key))
	}
	b, _, err := NewCodec(nil).EncodeTopology(TaskTopology, "task", 1, 3, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return &attemptDelivery{message: transport.Message{ID: id, Type: "task", Payload: b}, deliveryCount: 1}
}

func TestAbandonedHandlerKeepsConcurrencyKeyUntilItExits(t *testing.T) {
	eng := abandonKeyEngine(t)
	var unblock sync.WaitGroup
	unblock.Add(1)
	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		eng.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error {
			unblock.Wait() // ignores ctx on purpose
			return nil
		}, keyedDelivery(t, "a", "hot"), 0)
	}()
	select {
	case <-firstDone: // returns at abandonment while the handler goroutine still runs
	case <-time.After(2 * time.Second):
		t.Fatal("the first delivery was never abandoned")
	}
	if eng.abandonedActive.Load() != 1 {
		t.Fatalf("abandonedActive = %d, want 1", eng.abandonedActive.Load())
	}

	var secondRan atomic.Bool
	secondDone := make(chan struct{})
	go func() {
		defer close(secondDone)
		eng.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error {
			secondRan.Store(true)
			return nil
		}, keyedDelivery(t, "b", "hot"), 0)
	}()
	select {
	case <-secondDone:
		t.Fatalf("a second message with the same concurrency key ran (ran=%v) while the abandoned handler was still running", secondRan.Load())
	case <-time.After(300 * time.Millisecond):
	}

	unblock.Done() // the abandoned handler returns: the key must now be free
	select {
	case <-secondDone:
	case <-time.After(2 * time.Second):
		t.Fatal("the key was never released after the abandoned handler exited")
	}
	if !secondRan.Load() {
		t.Fatal("the second message did not run after the key was released")
	}
}

// A different key must not be blocked by an abandoned handler.
func TestAbandonedHandlerDoesNotBlockOtherKeys(t *testing.T) {
	eng := abandonKeyEngine(t)
	var unblock sync.WaitGroup
	unblock.Add(1)
	defer unblock.Done()
	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		eng.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error {
			unblock.Wait()
			return nil
		}, keyedDelivery(t, "a", "hot"), 0)
	}()
	<-firstDone

	var ran atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		eng.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error { ran.Store(true); return nil },
			keyedDelivery(t, "b", "cold"), 0)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("a message with a different key was blocked by an abandoned handler")
	}
	if !ran.Load() {
		t.Fatal("the other-key message did not run")
	}
}

// The normal path (handler returns in time) must still release the key.
func TestNormalCompletionReleasesConcurrencyKey(t *testing.T) {
	eng := abandonKeyEngine(t)
	for i, id := range []string{"a", "b", "c"} {
		done := make(chan struct{})
		go func() {
			defer close(done)
			eng.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error { return nil }, keyedDelivery(t, id, "hot"), 0)
		}()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatalf("delivery %d with key limit 1 never ran: the key from the previous delivery was not released", i+1)
		}
	}
}

// settleAbandoned runs one delivery whose handler hangs until released and
// returns the delivery and the release function.
func settleAbandoned(t *testing.T, eng *engine, attempt, maxAttempts int, handler Handler) *attemptDelivery {
	t.Helper()
	payload := func() []byte {
		b, _, err := NewCodec(nil).EncodeTopology(TaskTopology, "task", 1, maxAttempts, WithMessageID("x"))
		if err != nil {
			t.Fatal(err)
		}
		env, err := NewCodec(nil).Decode(b)
		if err != nil {
			t.Fatal(err)
		}
		env.Attempt = attempt
		out, _ := json.Marshal(env)
		return out
	}()
	d := &attemptDelivery{message: transport.Message{ID: "x", Type: "task", Payload: payload}, deliveryCount: attempt}
	done := make(chan struct{})
	go func() {
		defer close(done)
		eng.processDelivery(TaskTopology, "task", "", handler, d, maxAttempts)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("processDelivery did not return after the grace period")
	}
	return d
}

func TestAbandonedHandlerIsSettledAsTimeout(t *testing.T) {
	block := make(chan struct{})
	defer close(block)
	hang := func(context.Context, Job) error { <-block; return nil }

	t.Run("retries while attempts remain", func(t *testing.T) {
		d := settleAbandoned(t, abandonKeyEngine(t), 1, 3, hang)
		if d.acks != 0 || len(d.retries) != 1 || len(d.deadLetters) != 0 {
			t.Fatalf("acks=%d retries=%d dlq=%d, want one retry", d.acks, len(d.retries), len(d.deadLetters))
		}
		next, err := NewCodec(nil).Decode(d.retries[0].Payload)
		if err != nil || next.Attempt != 2 {
			t.Fatalf("retry attempt = %v (err %v), want 2", next, err)
		}
	})
	t.Run("dead-letters at max attempts with a fixed reason", func(t *testing.T) {
		d := settleAbandoned(t, abandonKeyEngine(t), 3, 3, hang)
		if d.acks != 0 || len(d.retries) != 0 || len(d.deadLetters) != 1 {
			t.Fatalf("acks=%d retries=%d dlq=%d, want one dead letter", d.acks, len(d.retries), len(d.deadLetters))
		}
		if got := d.deadLetters[0].Reason; got != "max_attempts_exceeded" {
			t.Fatalf("reason = %q", got)
		}
		if got := d.deadLetters[0].LastError; got != "handler_abandoned" {
			t.Fatalf("last error code = %q, want handler_abandoned", got)
		}
	})
}

// The hung handler returns success long after it was abandoned. That late result
// must not settle the delivery a second time.
func TestAbandonedHandlersLateResultIsDiscarded(t *testing.T) {
	eng := abandonKeyEngine(t)
	release := make(chan struct{})
	d := settleAbandoned(t, eng, 1, 3, func(context.Context, Job) error { <-release; return nil })
	close(release) // returns nil: success
	deadline := time.Now().Add(2 * time.Second)
	for eng.abandonedActive.Load() != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if eng.abandonedActive.Load() != 0 {
		t.Fatal("the abandoned goroutine never exited")
	}
	time.Sleep(50 * time.Millisecond)
	if d.acks != 0 || len(d.retries) != 1 || len(d.deadLetters) != 0 {
		t.Fatalf("after the late success: acks=%d retries=%d dlq=%d, want only the original retry", d.acks, len(d.retries), len(d.deadLetters))
	}
}

func TestAbandonedHandlerReportsTimeoutOutcomeAndMetric(t *testing.T) {
	m := &outcomeRecorder{}
	cfg := DefaultConfig()
	cfg.ProcessTimeout = 30 * time.Millisecond
	cfg.HandlerAbandonGrace = 30 * time.Millisecond
	cfg.MaxAbandonedHandlers = 100
	cfg.RetryPolicy = ConstantBackoff{}
	cfg.Metrics = m
	eng := newEngine(cfg, nil, NewCodec(nil))
	t.Cleanup(eng.cancel)
	t.Cleanup(eng.workerCancel)
	block := make(chan struct{})
	defer close(block)
	settleAbandoned(t, eng, 1, 3, func(context.Context, Job) error { <-block; return nil })
	if got := m.snapshot(); len(got) != 1 || got[0] != OutcomeTimeout {
		t.Fatalf("outcomes = %v, want [timeout]", got)
	}
}

// An abandoned handler is a handler timeout for dashboards and alerts too:
// EventBusHandlerFailures counts handler_failure{outcome="timeout"}.
func TestAbandonedHandlerCountsAsHandlerTimeoutFailure(t *testing.T) {
	m := &labeledRuntimeRecorder{}
	cfg := DefaultConfig()
	cfg.ProcessTimeout = 30 * time.Millisecond
	cfg.HandlerAbandonGrace = 30 * time.Millisecond
	cfg.MaxAbandonedHandlers = 100
	cfg.RetryPolicy = ConstantBackoff{}
	cfg.Metrics = m
	eng := newEngine(cfg, nil, NewCodec(nil))
	t.Cleanup(eng.cancel)
	t.Cleanup(eng.workerCancel)
	block := make(chan struct{})
	defer close(block)
	settleAbandoned(t, eng, 1, 3, func(context.Context, Job) error { <-block; return nil })
	m.mu.Lock()
	defer m.mu.Unlock()
	// processTimeout expiry already counts one timeout at the grace boundary on
	// the normal path; the abandon path must count exactly one, not zero or two.
	var timeouts int
	for _, f := range m.failures {
		if f == "timeout:task/task/" {
			timeouts++
		}
	}
	if timeouts != 1 {
		t.Fatalf("handler_failure timeouts = %d (%v), want exactly 1", timeouts, m.failures)
	}
}

// errHandlerAbandoned must stay a deadline error: code that asks
// errors.Is(err, context.DeadlineExceeded) (tracing, retry hooks) treats it as a timeout.
func TestHandlerAbandonedIsADeadlineError(t *testing.T) {
	if !errors.Is(errHandlerAbandoned, context.DeadlineExceeded) {
		t.Fatal("errHandlerAbandoned must wrap context.DeadlineExceeded")
	}
	if got := safeErrorCode(errHandlerAbandoned); got != "handler_abandoned" {
		t.Fatalf("error code = %q, want handler_abandoned", got)
	}
}
