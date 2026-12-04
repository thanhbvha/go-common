package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func TestConfigValidateFillsDefaultsForNewFields(t *testing.T) {
	cfg := Config{}
	if err := cfg.Validate(); err != nil {
		t.Fatal(err)
	}
	want := DefaultConfig()
	if cfg.SettleTimeout != want.SettleTimeout || cfg.HeartbeatTimeout != want.HeartbeatTimeout ||
		cfg.CloseTimeout != want.CloseTimeout || cfg.DedupeTTL != want.DedupeTTL ||
		cfg.DedupeCleanupTimeout != want.DedupeCleanupTimeout || cfg.Reconnect != want.Reconnect {
		t.Fatalf("zero Config did not take defaults: %+v", cfg)
	}
	if cfg.PublishTimeout != 0 {
		t.Fatalf("PublishTimeout = %v, want 0 (no extra timeout)", cfg.PublishTimeout)
	}
}

// blockingPublishTransport blocks Publish until its context ends.
type blockingPublishTransport struct{ benchmarkTransport }

func (*blockingPublishTransport) Publish(ctx context.Context, _ transport.Topology, _ transport.Message) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestPublishTimeoutBoundsPublish(t *testing.T) {
	cfg := DefaultConfig()
	cfg.PublishTimeout = 20 * time.Millisecond
	b, err := Open(cfg, WithTransport(&blockingPublishTransport{}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close(context.Background()) })
	if err := b.DeclareTask("task"); err != nil {
		t.Fatal(err)
	}
	if err := b.Enqueue(context.Background(), "task", 1); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Enqueue error = %v, want DeadlineExceeded", err)
	}
}

func TestConfigDedupeTTLIsDefaultReservationTTL(t *testing.T) {
	backend := &observationTransport{reserved: true}
	cfg := DefaultConfig()
	cfg.DedupeTTL = time.Hour
	b, err := Open(cfg, WithTransport(backend))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close(context.Background())
	if err := b.DeclareTask("task"); err != nil {
		t.Fatal(err)
	}
	if err := b.Enqueue(context.Background(), "task", 1, WithDedupeKey("k")); err != nil {
		t.Fatal(err)
	}
	if backend.reserveTTL != time.Hour {
		t.Fatalf("reservation TTL = %v, want 1h", backend.reserveTTL)
	}
}

// A topology-level WithProcessTimeout must override Config.ProcessTimeout for
// the handler context.
func TestTopologyProcessTimeoutOverridesConfig(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ProcessTimeout = time.Hour
	cfg.RetryPolicy = ConstantBackoff{}
	e := newEngine(cfg, nil, NewCodec(nil))
	defer e.cancel()
	defer e.workerCancel()
	e.taskTopologies["task"] = Topology{Kind: TaskTopology, JobType: "task", Options: map[string]any{
		"eventbus.process_timeout": 30 * time.Millisecond,
	}}
	payload, err := json.Marshal(Envelope{
		V: 3, ID: "job-id", Kind: TaskTopology, Type: "task",
		Payload: json.RawMessage(`{}`), Attempt: 1, MaxAttempts: 3, CreatedAt: time.Now().UnixMilli(),
	})
	if err != nil {
		t.Fatal(err)
	}
	d := &attemptDelivery{message: transport.Message{ID: "job-id", Type: "task", Payload: payload}, deliveryCount: 1}
	start := time.Now()
	e.processDelivery(TaskTopology, "task", "", func(ctx context.Context, _ Job) error {
		<-ctx.Done()
		return ctx.Err()
	}, d, 0)
	if elapsed := time.Since(start); elapsed > 10*time.Second {
		t.Fatalf("handler ran %v; topology timeout ignored", elapsed)
	}
	if len(d.retries) != 1 {
		t.Fatalf("retries = %d, want 1 after timeout", len(d.retries))
	}
}
