package eventbus

import (
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// envPayload builds a valid serialized Envelope for use in test deliveries.
func envPayload(t *testing.T, attempt, maxAttempts int) []byte {
	t.Helper()
	b, err := json.Marshal(Envelope{
		V: 3, ID: "job-1", Kind: TaskTopology, Type: "task",
		Payload:     json.RawMessage(`{}`),
		Attempt:     attempt,
		MaxAttempts: maxAttempts,
		CreatedAt:   time.Now().UnixMilli(),
	})
	if err != nil {
		t.Fatalf("marshal envelope: %v", err)
	}
	return b
}

// TestWatchdogAbandonReleasesWorker verifies that a handler that ignores ctx
// and never returns causes the worker slot to be released after
// ProcessTimeout + HandlerAbandonGrace, the delivery is settled as a timeout
// (one retry here, no ack, no DLQ), and the abandoned handler is counted.
// Before the chaos soak found that an unsettled delivery stops Redis and Kafka
// consumption, the delivery was left unsettled.
func TestWatchdogAbandonReleasesWorker(t *testing.T) {
	// Use a very short grace so the test does not take forever.
	cfg := DefaultConfig()
	cfg.ProcessTimeout = 20 * time.Millisecond
	cfg.HandlerAbandonGrace = 30 * time.Millisecond
	cfg.MaxAbandonedHandlers = 2
	cfg.RetryPolicy = ConstantBackoff{}
	eng := newEngine(cfg, nil, NewCodec(nil))
	defer eng.cancel()
	defer eng.workerCancel()

	var unblockAll sync.WaitGroup
	handlerBlocked := make(chan struct{}) // closed when handler is in flight

	delivery := &attemptDelivery{
		message:       transport.Message{ID: "job-1", Type: "task", Payload: envPayload(t, 1, 3)},
		deliveryCount: 1,
	}

	unblockAll.Add(1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		eng.processDelivery(TaskTopology, "task", "", func(ctx context.Context, _ Job) error {
			close(handlerBlocked)
			unblockAll.Wait() // block until test says go
			return nil
		}, delivery, 0)
	}()

	<-handlerBlocked
	// processDelivery should return quickly (watchdog fires after ~50ms total).
	select {
	case <-done:
		// Good: worker slot released.
	case <-time.After(300 * time.Millisecond):
		t.Fatal("processDelivery did not return after grace period")
	}

	// The delivery is settled as a timeout: a retry (attempt 1 of 3), never an ack.
	if delivery.acks != 0 || len(delivery.retries) != 1 || len(delivery.deadLetters) != 0 {
		t.Errorf("delivery should be settled as one retry, got acks=%d retries=%d dlq=%d",
			delivery.acks, len(delivery.retries), len(delivery.deadLetters))
	}
	// Bus should track one abandoned handler.
	if eng.abandonedTotal.Load() != 1 {
		t.Errorf("abandonedTotal = %d, want 1", eng.abandonedTotal.Load())
	}
	unblockAll.Done() // let the goroutine exit
}

// TestWatchdogDegradedOnThreshold verifies that the bus becomes degraded once
// MaxAbandonedHandlers concurrent abandoned goroutines exist.
func TestWatchdogDegradedOnThreshold(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ProcessTimeout = 20 * time.Millisecond
	cfg.HandlerAbandonGrace = 20 * time.Millisecond
	cfg.MaxAbandonedHandlers = 1
	cfg.RetryPolicy = ConstantBackoff{}
	eng := newEngine(cfg, nil, NewCodec(nil))
	defer eng.cancel()
	defer eng.workerCancel()

	var unblock sync.WaitGroup
	unblock.Add(1)
	reached := make(chan struct{})

	go func() {
		eng.processDelivery(TaskTopology, "task", "", func(ctx context.Context, _ Job) error {
			close(reached)
			unblock.Wait()
			return nil
		}, &attemptDelivery{
			message:       transport.Message{ID: "j1", Type: "task", Payload: envPayload(t, 1, 3)},
			deliveryCount: 1,
		}, 0)
	}()

	<-reached
	// wait for watchdog to fire
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if eng.isDegraded() {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !eng.isDegraded() {
		t.Error("bus should be degraded after MaxAbandonedHandlers exceeded")
	}
	unblock.Done()
}

// TestWatchdogAbandonedActiveDecrementsOnExit verifies the active gauge falls
// back to zero after the abandoned goroutine finally returns.
func TestWatchdogAbandonedActiveDecrementsOnExit(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ProcessTimeout = 20 * time.Millisecond
	cfg.HandlerAbandonGrace = 20 * time.Millisecond
	cfg.MaxAbandonedHandlers = 8
	cfg.RetryPolicy = ConstantBackoff{}
	eng := newEngine(cfg, nil, NewCodec(nil))
	defer eng.cancel()
	defer eng.workerCancel()

	var exited atomic.Bool
	unblock := make(chan struct{})

	reached := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		eng.processDelivery(TaskTopology, "task", "", func(ctx context.Context, _ Job) error {
			close(reached)
			<-unblock // wait for explicit release
			exited.Store(true)
			return nil
		}, &attemptDelivery{
			message:       transport.Message{ID: "j1", Type: "task", Payload: envPayload(t, 1, 3)},
			deliveryCount: 1,
		}, 0)
	}()

	<-reached
	// Wait for processDelivery to return (worker released by watchdog).
	select {
	case <-done:
	case <-time.After(300 * time.Millisecond):
		t.Fatal("processDelivery did not return after grace")
	}
	if eng.abandonedActive.Load() != 1 {
		t.Errorf("abandonedActive should be 1 after watchdog, got %d", eng.abandonedActive.Load())
	}
	// Let the goroutine exit.
	close(unblock)
	deadline := time.Now().Add(200 * time.Millisecond)
	for time.Now().Before(deadline) {
		if eng.abandonedActive.Load() == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if eng.abandonedActive.Load() != 0 {
		t.Errorf("abandonedActive should return to 0 after goroutine exits, got %d", eng.abandonedActive.Load())
	}
}

// TestSettleRetryOnTransientFailure verifies that settleDelivery retries when
// Settle returns a transient error and eventually succeeds.
func TestSettleRetryOnTransientFailure(t *testing.T) {
	cfg := DefaultConfig()
	cfg.SettleRetries = 2
	eng := newEngine(cfg, nil, NewCodec(nil))
	defer eng.cancel()
	defer eng.workerCancel()

	var calls int
	d := &retryingSettleDelivery{
		message:   transport.Message{ID: "x", Type: "task"},
		failTimes: 1, // fail once, succeed on second try
		callCount: &calls,
	}
	ok := eng.settleDelivery(d, transport.Decision{Kind: transport.DecisionAck}, MetricLabels{}, "x")
	if !ok {
		t.Error("settleDelivery should succeed after retry")
	}
	if calls != 2 {
		t.Errorf("Settle called %d times, want 2", calls)
	}
	if d.acks != 1 {
		t.Errorf("acks = %d, want 1", d.acks)
	}
}

// TestSettleRetryExhausted verifies that settleDelivery gives up after all
// retries are spent and returns false.
func TestSettleRetryExhausted(t *testing.T) {
	cfg := DefaultConfig()
	cfg.SettleRetries = 2
	eng := newEngine(cfg, nil, NewCodec(nil))
	defer eng.cancel()
	defer eng.workerCancel()

	var calls int
	d := &retryingSettleDelivery{
		message:   transport.Message{ID: "x", Type: "task"},
		failTimes: 10, // always fail
		callCount: &calls,
	}
	ok := eng.settleDelivery(d, transport.Decision{Kind: transport.DecisionAck}, MetricLabels{}, "x")
	if ok {
		t.Error("settleDelivery should fail after exhausting retries")
	}
	if calls != 3 { // 1 initial + 2 retries
		t.Errorf("Settle called %d times, want 3", calls)
	}
}

// TestShutdownTimeoutReturnsEarly verifies that Drain returns quickly when
// ShutdownTimeout is set and a handler blocks forever.
func TestShutdownTimeoutReturnsEarly(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ShutdownTimeout = 50 * time.Millisecond
	cfg.ProcessTimeout = 60 * time.Second // handler not timed out by ProcessTimeout
	cfg.HandlerAbandonGrace = 60 * time.Second
	cfg.RetryPolicy = ConstantBackoff{}

	bus, err := Open(cfg, WithTransport(&blockingTransport{}))
	if err != nil {
		t.Fatal(err)
	}
	bus.DeclareTask("block", handlerFuncOpt())
	bus.HandleTask("block", func(ctx context.Context, _ Job) error {
		<-ctx.Done()
		return ctx.Err()
	})
	ctx := context.Background()
	if err := bus.Start(ctx); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	// Drain with background context — should respect ShutdownTimeout.
	_ = bus.Drain(ctx)
	elapsed := time.Since(start)
	if elapsed > 500*time.Millisecond {
		t.Errorf("Drain took %v, want ≤500ms (ShutdownTimeout=50ms)", elapsed)
	}
}

// --- helpers ---

type retryingSettleDelivery struct {
	message   transport.Message
	acks      int
	failTimes int // how many times Settle fails before succeeding
	callCount *int
	settled   transport.SettlementGuard
}

func (d *retryingSettleDelivery) Message() transport.Message { return d.message }
func (d *retryingSettleDelivery) DeliveryAttempt() int       { return 1 }
func (d *retryingSettleDelivery) Settle(_ context.Context, decision transport.Decision) error {
	*d.callCount++
	if *d.callCount <= d.failTimes {
		return context.DeadlineExceeded // transient
	}
	return d.settled.Settle(decision, func() error {
		if decision.Kind == transport.DecisionAck {
			d.acks++
		}
		return nil
	})
}
func (d *retryingSettleDelivery) Heartbeat(context.Context) error { return nil }

// blockingTransport is a minimal transport that never delivers anything,
// used to test shutdown behaviour without real broker interaction.
type blockingTransport struct{}

func (blockingTransport) Capabilities() transport.Capabilities                         { return transport.Capabilities{} }
func (blockingTransport) EnsureTopology(_ context.Context, _ transport.Topology) error { return nil }
func (blockingTransport) Consume(ctx context.Context, _ transport.Subscription, _ func(transport.Delivery)) error {
	<-ctx.Done()
	return ctx.Err()
}
func (blockingTransport) Publish(_ context.Context, _ transport.Topology, _ transport.Message) error {
	return nil
}
func (blockingTransport) PublishAt(_ context.Context, _ transport.Topology, _ transport.Message, _ time.Time) error {
	return nil
}
func (blockingTransport) Close(_ context.Context) error { return nil }
func (blockingTransport) Name() string                  { return "blocking" }
func (blockingTransport) Ping(_ context.Context) error  { return nil }

func handlerFuncOpt() TaskOption {
	return TaskOption(func(t *Topology) { /* no-op */ })
}
