package eventbus_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// --- minimal in-process transport for health tests ---

type healthTestTransport struct {
	mu       sync.Mutex
	consume  func(ctx context.Context, sub transport.Subscription, deliver func(transport.Delivery)) error
	topology transport.Topology
}

func (t *healthTestTransport) Publish(_ context.Context, _ transport.Topology, _ transport.Message) error {
	return nil
}
func (t *healthTestTransport) PublishAt(_ context.Context, _ transport.Topology, _ transport.Message, _ time.Time) error {
	return nil
}
func (t *healthTestTransport) Consume(ctx context.Context, sub transport.Subscription, deliver func(transport.Delivery)) error {
	t.mu.Lock()
	fn := t.consume
	t.mu.Unlock()
	if fn != nil {
		return fn(ctx, sub, deliver)
	}
	<-ctx.Done()
	return ctx.Err()
}
func (t *healthTestTransport) EnsureTopology(_ context.Context, topo transport.Topology) error {
	t.mu.Lock()
	t.topology = topo
	t.mu.Unlock()
	return nil
}
func (t *healthTestTransport) Ping(_ context.Context) error         { return nil }
func (t *healthTestTransport) Close(_ context.Context) error        { return nil }
func (t *healthTestTransport) Name() string                         { return "health-test" }
func (t *healthTestTransport) Capabilities() transport.Capabilities { return transport.Capabilities{} }

// openHealthBus opens a bus with the given transport and one task handler.
// The handler blocks until handlerCtx is cancelled.
func openHealthBus(t *testing.T, tr transport.Transport) eventbus.Bus {
	t.Helper()
	cfg := eventbus.DefaultConfig()
	b, err := eventbus.Open(cfg, eventbus.WithTransport(tr))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	return b
}

// TestStatusEmptyBeforeStart verifies Status returns empty list before Start.
func TestStatusEmptyBeforeStart(t *testing.T) {
	tr := &healthTestTransport{}
	b := openHealthBus(t, tr)
	statuses, err := eventbus.StatusOf(b)
	if err != nil {
		t.Fatalf("StatusOf: %v", err)
	}
	if len(statuses) != 0 {
		t.Fatalf("want 0 statuses before start, got %d", len(statuses))
	}
}

// TestStatusRunningAfterStart verifies that after Start a task consumer reaches running.
func TestStatusRunningAfterStart(t *testing.T) {
	var consumeStarted atomic.Bool
	started := make(chan struct{})
	tr := &healthTestTransport{
		consume: func(ctx context.Context, _ transport.Subscription, _ func(transport.Delivery)) error {
			if consumeStarted.CompareAndSwap(false, true) {
				close(started)
			}
			<-ctx.Done()
			return ctx.Err()
		},
	}
	b := openHealthBus(t, tr)
	if err := b.DeclareTask("job1"); err != nil {
		t.Fatalf("DeclareTask: %v", err)
	}
	if err := b.HandleTask("job1", func(_ context.Context, _ eventbus.Job) error { return nil }); err != nil {
		t.Fatalf("HandleTask: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer b.Stop(context.Background()) //nolint:errcheck

	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("timeout waiting for consumer to start")
	}
	// Give state machine time to flip to running.
	time.Sleep(20 * time.Millisecond)

	statuses, err := eventbus.StatusOf(b)
	if err != nil {
		t.Fatalf("StatusOf: %v", err)
	}
	if len(statuses) != 1 {
		t.Fatalf("want 1 status, got %d", len(statuses))
	}
	if statuses[0].State != eventbus.ConsumerRunning {
		t.Fatalf("want running, got %s", statuses[0].State)
	}
	if statuses[0].Name != "job1" {
		t.Fatalf("want name=job1, got %q", statuses[0].Name)
	}
}

// TestReadyReturnNilWhenRunning verifies Ready() returns nil while consumer is running.
func TestReadyReturnNilWhenRunning(t *testing.T) {
	started := make(chan struct{})
	var once sync.Once
	tr := &healthTestTransport{
		consume: func(ctx context.Context, _ transport.Subscription, _ func(transport.Delivery)) error {
			once.Do(func() { close(started) })
			<-ctx.Done()
			return ctx.Err()
		},
	}
	b := openHealthBus(t, tr)
	if err := b.DeclareTask("job2"); err != nil {
		t.Fatal(err)
	}
	if err := b.HandleTask("job2", func(_ context.Context, _ eventbus.Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := b.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer b.Stop(context.Background()) //nolint:errcheck

	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("timeout")
	}
	time.Sleep(20 * time.Millisecond)

	if err := eventbus.ReadyOf(b); err != nil {
		t.Fatalf("Ready: want nil, got %v", err)
	}
}

// TestStatusOf_NotSupported verifies StatusOf returns ErrNotSupported for a bare Bus wrapper.
func TestStatusOf_NotSupported(t *testing.T) {
	_, err := eventbus.StatusOf(noHealthBus{})
	if !errors.Is(err, transport.ErrNotSupported) {
		t.Fatalf("want ErrNotSupported, got %v", err)
	}
}

// noHealthBus is a Bus implementation that does not embed HealthReporter.
type noHealthBus struct{}

func (noHealthBus) DeclareTask(_ string, _ ...eventbus.TaskOption) error   { return nil }
func (noHealthBus) HandleTask(_ string, _ eventbus.Handler) error          { return nil }
func (noHealthBus) DeclareEvent(_ string, _ ...eventbus.EventOption) error { return nil }
func (noHealthBus) Start(_ context.Context) error                          { return nil }
func (noHealthBus) Stop(_ context.Context) error                           { return nil }
func (noHealthBus) Drain(_ context.Context) error                          { return nil }
func (noHealthBus) Close(_ context.Context) error                          { return nil }
func (noHealthBus) Enqueue(_ context.Context, _ string, _ any, _ ...eventbus.JobOption) error {
	return nil
}
func (noHealthBus) EnqueueWithResult(_ context.Context, _ string, _ any, _ ...eventbus.JobOption) (eventbus.PublicationResult, error) {
	return eventbus.PublicationResult{}, nil
}
func (noHealthBus) EnqueueBatch(_ context.Context, _ string, _ []eventbus.BatchJob) error {
	return nil
}
func (noHealthBus) EnqueueBatchWithResult(_ context.Context, _ string, _ []eventbus.BatchJob) (eventbus.BatchPublicationResult, error) {
	return eventbus.BatchPublicationResult{}, nil
}
func (noHealthBus) Publish(_ context.Context, _ string, _ any, _ ...eventbus.JobOption) error {
	return nil
}
func (noHealthBus) PublishWithResult(_ context.Context, _ string, _ any, _ ...eventbus.JobOption) (eventbus.PublicationResult, error) {
	return eventbus.PublicationResult{}, nil
}
func (noHealthBus) Subscribe(_ string, _ string, _ eventbus.Handler, _ ...eventbus.SubscriberOption) error {
	return nil
}
func (noHealthBus) TopologyStats(_ context.Context, _ eventbus.TopologyRef) (transport.TopologyStats, error) {
	return transport.TopologyStats{}, nil
}
func (noHealthBus) SubscriberStats(_ context.Context, _, _ string) (transport.TopologyStats, error) {
	return transport.TopologyStats{}, nil
}
func (noHealthBus) ListDeadLetters(_ context.Context, _ eventbus.TopologyRef, _ string, _ int) (transport.DLQPage, error) {
	return transport.DLQPage{}, nil
}
func (noHealthBus) CountDeadLetters(_ context.Context, _ eventbus.TopologyRef) (int64, error) {
	return 0, nil
}
func (noHealthBus) RequeueDeadLetters(_ context.Context, _ eventbus.TopologyRef, _ []string) error {
	return nil
}
func (noHealthBus) PurgeDeadLetters(_ context.Context, _ eventbus.TopologyRef) error { return nil }
func (noHealthBus) Ping(_ context.Context) error                                     { return nil }
func (noHealthBus) Pause(_ context.Context, _ string) error                          { return nil }
func (noHealthBus) Resume(_ context.Context, _ string) error                         { return nil }
func (noHealthBus) DrainTopology(_ context.Context, _ string) error                  { return nil }

// TestConsumerStateString verifies the string representation of each state.
func TestConsumerStateString(t *testing.T) {
	cases := []struct {
		state eventbus.ConsumerState
		want  string
	}{
		{eventbus.ConsumerStarting, "starting"},
		{eventbus.ConsumerRunning, "running"},
		{eventbus.ConsumerReconnecting, "reconnecting"},
		{eventbus.ConsumerPaused, "paused"},
		{eventbus.ConsumerStoppedPanicStorm, "stopped_panic_storm"},
		{eventbus.ConsumerStopped, "stopped"},
	}
	for _, tc := range cases {
		if got := tc.state.String(); got != tc.want {
			t.Errorf("state %d: want %q, got %q", tc.state, tc.want, got)
		}
	}
}
