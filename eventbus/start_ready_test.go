package eventbus_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// gateTransport blocks Consume until gate is closed, then blocks until ctx is done.
type gateTransport struct {
	gate chan struct{}
}

func (t *gateTransport) Publish(_ context.Context, _ transport.Topology, _ transport.Message) error {
	return nil
}
func (t *gateTransport) PublishAt(_ context.Context, _ transport.Topology, _ transport.Message, _ time.Time) error {
	return nil
}
func (t *gateTransport) Consume(ctx context.Context, _ transport.Subscription, _ func(transport.Delivery)) error {
	select {
	case <-t.gate:
	case <-ctx.Done():
		return ctx.Err()
	}
	<-ctx.Done()
	return ctx.Err()
}
func (t *gateTransport) EnsureTopology(_ context.Context, _ transport.Topology) error { return nil }
func (t *gateTransport) Ping(_ context.Context) error                                 { return nil }
func (t *gateTransport) Close(_ context.Context) error                                { return nil }
func (t *gateTransport) Name() string                                                 { return "gate" }
func (t *gateTransport) Capabilities() transport.Capabilities                         { return transport.Capabilities{} }

func openGateBus(t *testing.T, tr transport.Transport, jobType string) eventbus.Bus {
	t.Helper()
	cfg := eventbus.DefaultConfig()
	b, err := eventbus.Open(cfg, eventbus.WithTransport(tr))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := b.DeclareTask(jobType); err != nil {
		t.Fatalf("DeclareTask: %v", err)
	}
	if err := b.HandleTask(jobType, func(_ context.Context, _ eventbus.Job) error { return nil }); err != nil {
		t.Fatalf("HandleTask: %v", err)
	}
	return b
}

// TestStartReadyWaitsForConsumerRunning verifies StartReady blocks until the
// consumer reaches running.
func TestStartReadyWaitsForConsumerRunning(t *testing.T) {
	gate := make(chan struct{})
	tr := &gateTransport{gate: gate}
	b := openGateBus(t, tr, "ready-job")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var wg sync.WaitGroup
	wg.Add(1)
	var startErr error
	go func() {
		defer wg.Done()
		startErr = eventbus.StartReadyOf(b, ctx)
	}()

	// Give StartReady time to call Start and block on readyCh.
	time.Sleep(30 * time.Millisecond)

	// Close gate → consumer enters Consume → setRunning → closes readyCh.
	close(gate)

	wg.Wait()
	if startErr != nil {
		t.Fatalf("StartReadyOf: want nil, got %v", startErr)
	}
	if err := b.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// TestStartReadyNoConsumers verifies StartReady returns nil immediately when
// there are no registered handlers.
func TestStartReadyNoConsumers(t *testing.T) {
	tr := &gateTransport{gate: make(chan struct{})}
	cfg := eventbus.DefaultConfig()
	b, err := eventbus.Open(cfg, eventbus.WithTransport(tr))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := eventbus.StartReadyOf(b, ctx); err != nil {
		t.Fatalf("StartReadyOf no-consumers: want nil, got %v", err)
	}
	if err := b.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// TestStartReadyCtxCancel verifies StartReady returns ctx.Err() when ctx is
// cancelled before Start can complete.
func TestStartReadyCtxCancel(t *testing.T) {
	tr := &gateTransport{gate: make(chan struct{})}
	b := openGateBus(t, tr, "cancel-job")

	// Pre-cancel ctx so Start itself returns ctx.Err() immediately.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := eventbus.StartReadyOf(b, ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	// Bus was never started; Stop is a no-op.
	_ = b.Stop(context.Background())
}

// TestStartReadyOf_NotSupported verifies StartReadyOf returns ErrNotSupported
// for a Bus that does not implement StartReady.
func TestStartReadyOf_NotSupported(t *testing.T) {
	err := eventbus.StartReadyOf(noHealthBus{}, context.Background())
	if !errors.Is(err, transport.ErrNotSupported) {
		t.Fatalf("want ErrNotSupported, got %v", err)
	}
}
