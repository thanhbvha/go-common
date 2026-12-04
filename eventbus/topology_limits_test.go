package eventbus

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

type capturingTransport struct {
	benchmarkTransport
	mu   sync.Mutex
	sent []transport.Message
}

func (c *capturingTransport) Publish(_ context.Context, _ transport.Topology, msg transport.Message) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent = append(c.sent, msg)
	return nil
}

func TestTopologyLimitsResolution(t *testing.T) {
	cfg := DefaultConfig()
	e := newEngine(cfg, &benchmarkTransport{}, nil)
	defaults := e.topologyLimits(Topology{})
	if defaults.concurrency != cfg.Concurrency || defaults.prefetch != cfg.Prefetch || defaults.maxPayloadBytes != cfg.MaxPayloadBytes || defaults.maxAttempts != 0 || defaults.processTimeout != cfg.ProcessTimeout {
		t.Fatalf("defaults = %+v", defaults)
	}
	got := e.topologyLimits(Topology{Options: map[string]any{
		"eventbus.concurrency":       3,
		"eventbus.prefetch":          5,
		"eventbus.max_attempts":      7,
		"eventbus.max_payload_bytes": 1234,
		"eventbus.process_timeout":   time.Second,
	}})
	want := topologyLimits{concurrency: 3, prefetch: 5, maxAttempts: 7, maxPayloadBytes: 1234, processTimeout: time.Second}
	if got != want {
		t.Fatalf("overrides = %+v, want %+v", got, want)
	}
	ignored := e.topologyLimits(Topology{Options: map[string]any{
		"eventbus.concurrency":       0,
		"eventbus.prefetch":          -1,
		"eventbus.max_attempts":      "x",
		"eventbus.max_payload_bytes": 0,
		"eventbus.process_timeout":   time.Duration(0),
	}})
	if ignored != defaults {
		t.Fatalf("non-positive or mistyped overrides must be ignored: %+v", ignored)
	}
}

func TestPublishUsesTopologyMaxAttempts(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []TopologyOption
		want int
	}{
		{name: "topology override", opts: []TopologyOption{WithMaxAttempts(7)}, want: 7},
		{name: "config default", want: DefaultConfig().MaxAttempts},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := &capturingTransport{}
			b, err := Open(DefaultConfig(), WithTransport(backend))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = b.Close(context.Background()) })
			if err := b.DeclareTask("task", tc.opts...); err != nil {
				t.Fatal(err)
			}
			if err := b.Enqueue(context.Background(), "task", 1); err != nil {
				t.Fatal(err)
			}
			var env Envelope
			if err := json.Unmarshal(backend.sent[0].Payload, &env); err != nil {
				t.Fatal(err)
			}
			if env.MaxAttempts != tc.want {
				t.Fatalf("envelope MaxAttempts = %d, want %d", env.MaxAttempts, tc.want)
			}
		})
	}
}
