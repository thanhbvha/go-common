package eventbus

import (
	"context"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// panicTransport is a minimal transport whose Consume calls deliverFn with a
// delivery that will make the worker panic. After panicCount panics it blocks
// on ctx.Done() so the consumer goroutine stays alive for state inspection.
type panicTransport struct {
	panicCount int
	calls      int
}

func (p *panicTransport) Capabilities() transport.Capabilities                         { return transport.Capabilities{} }
func (p *panicTransport) EnsureTopology(_ context.Context, _ transport.Topology) error { return nil }
func (p *panicTransport) Publish(_ context.Context, _ transport.Topology, _ transport.Message) error {
	return nil
}
func (p *panicTransport) PublishAt(_ context.Context, _ transport.Topology, _ transport.Message, _ time.Time) error {
	return nil
}
func (p *panicTransport) Close(_ context.Context) error { return nil }
func (p *panicTransport) Name() string                  { return "panic" }
func (p *panicTransport) Ping(_ context.Context) error  { return nil }
func (p *panicTransport) Consume(ctx context.Context, _ transport.Subscription, deliver func(transport.Delivery)) error {
	p.calls++
	if p.calls <= p.panicCount {
		deliver(panicDelivery{})
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

// panicDelivery is a Delivery whose Settle panics, triggering ErrRecoveredPanic.
type panicDelivery struct{}

func (panicDelivery) Message() transport.Message      { return transport.Message{ID: "p", Type: "task"} }
func (panicDelivery) DeliveryAttempt() int            { return 1 }
func (panicDelivery) Heartbeat(context.Context) error { return nil }
func (panicDelivery) Settle(_ context.Context, _ transport.Decision) error {
	panic("test panic")
}

// waitConsumerState polls until the consumer reaches the target state or times out.
func waitConsumerState(t *testing.T, b Bus, ref TopologyRef, group string, want ConsumerState, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		statuses, err := StatusOf(b)
		if err != nil {
			t.Fatalf("StatusOf: %v", err)
		}
		for _, s := range statuses {
			if s.Name == ref.Name && s.Group == group {
				if s.State == want {
					return
				}
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	statuses, _ := StatusOf(b)
	t.Fatalf("consumer %s/%s did not reach state %s within %v; statuses=%v", ref.Name, group, want, timeout, statuses)
}

// TestPanicStormCooldownRestartsConsumer verifies that with PanicStormCooldown > 0,
// the consumer automatically restarts after maxConsecutiveConsumerPanics panics.
func TestPanicStormCooldownRestartsConsumer(t *testing.T) {
	cfg := DefaultConfig()
	cfg.PanicStormCooldown = 50 * time.Millisecond
	cfg.RetryPolicy = ConstantBackoff{}

	pt := &panicTransport{panicCount: maxConsecutiveConsumerPanics}
	b, err := Open(cfg, WithTransport(pt))
	if err != nil {
		t.Fatal(err)
	}
	if err := b.DeclareTask("job", handlerFuncOpt()); err != nil {
		t.Fatal(err)
	}
	if err := b.HandleTask("job", func(ctx context.Context, _ Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := b.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer b.Close(context.Background())

	// Consumer should pass through stopped_panic_storm and re-enter running.
	waitConsumerState(t, b, TaskRef("job"), "", ConsumerRunning, 2*time.Second)
}

// TestRestartConsumerManual verifies that with PanicStormCooldown == 0,
// RestartConsumer unblocks the stopped consumer.
func TestRestartConsumerManual(t *testing.T) {
	cfg := DefaultConfig()
	// PanicStormCooldown == 0 (default): manual restart required.
	cfg.RetryPolicy = ConstantBackoff{}

	pt := &panicTransport{panicCount: maxConsecutiveConsumerPanics}
	b, err := Open(cfg, WithTransport(pt))
	if err != nil {
		t.Fatal(err)
	}
	if err := b.DeclareTask("job", handlerFuncOpt()); err != nil {
		t.Fatal(err)
	}
	if err := b.HandleTask("job", func(ctx context.Context, _ Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := b.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer b.Close(context.Background())

	// Wait for the consumer to stop after the panic storm.
	waitConsumerState(t, b, TaskRef("job"), "", ConsumerStoppedPanicStorm, 2*time.Second)

	// RestartConsumer should unblock the goroutine.
	if err := RestartConsumerOf(b, context.Background(), TaskRef("job"), ""); err != nil {
		t.Fatalf("RestartConsumerOf: %v", err)
	}

	// Consumer should become running again (panicTransport stops panicking after panicCount calls).
	waitConsumerState(t, b, TaskRef("job"), "", ConsumerRunning, 2*time.Second)
}

// TestRestartConsumerWrongState verifies that RestartConsumer returns an error
// when the consumer is not in stopped_panic_storm.
func TestRestartConsumerWrongState(t *testing.T) {
	cfg := DefaultConfig()
	cfg.RetryPolicy = ConstantBackoff{}

	b, err := Open(cfg, WithTransport(&blockingTransport{}))
	if err != nil {
		t.Fatal(err)
	}
	if err := b.DeclareTask("job", handlerFuncOpt()); err != nil {
		t.Fatal(err)
	}
	if err := b.HandleTask("job", func(ctx context.Context, _ Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := b.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	defer b.Close(context.Background())

	// Consumer should be running (blockingTransport never panics).
	waitConsumerState(t, b, TaskRef("job"), "", ConsumerRunning, time.Second)

	if err := RestartConsumerOf(b, context.Background(), TaskRef("job"), ""); err == nil {
		t.Fatal("expected error when restarting a non-stopped_panic_storm consumer")
	}
}

// TestResetDegraded verifies that ResetDegraded clears the degraded flag.
func TestResetDegraded(t *testing.T) {
	cfg := DefaultConfig()
	eng := newEngine(cfg, nil, NewCodec(nil))
	defer eng.cancel()
	defer eng.workerCancel()

	eng.degraded.Store(true)
	if !eng.isDegraded() {
		t.Fatal("expected degraded to be true")
	}

	b := &bus{cfg: cfg, engine: eng}
	if err := b.ResetDegraded(context.Background()); err != nil {
		t.Fatalf("ResetDegraded: %v", err)
	}
	if eng.isDegraded() {
		t.Error("expected degraded to be false after ResetDegraded")
	}
}
