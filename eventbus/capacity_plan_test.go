package eventbus

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
)

func TestCapacityPlanFailsBeforeProvisioning(t *testing.T) {
	backend := &lifecycleTransport{}
	cfg := DefaultConfig()
	cfg.MaxTopologies = 1
	bus, err := Open(cfg, WithTransport(backend))
	if err != nil {
		t.Fatal(err)
	}
	if err := bus.DeclareTask("one"); err != nil {
		t.Fatal(err)
	}
	if err := bus.DeclareTask("two"); err != nil {
		t.Fatal(err)
	}
	if err := bus.Start(context.Background()); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Start = %v", err)
	}
	if backend.provisions.Load() != 0 {
		t.Fatalf("provisions = %d", backend.provisions.Load())
	}
	if err := bus.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func noop(context.Context, Job) error { return nil }

// inflightBus declares: task "a" (defaults 10+20 slots), task "b"
// (2+3 slots, 1000-byte payloads) and event subscriber "ev/s" (defaults).
func inflightBus(t *testing.T, max int64) (Bus, *lifecycleTransport) {
	t.Helper()
	backend := &lifecycleTransport{}
	cfg := DefaultConfig()
	cfg.MaxInflightBytes = max
	bus, err := Open(cfg, WithTransport(backend))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bus.Close(context.Background()) })
	for _, step := range []error{
		bus.DeclareTask("a"), bus.HandleTask("a", noop),
		bus.DeclareTask("b", WithConcurrency(2), WithPrefetch(3), WithMaxPayloadBytes(1000)), bus.HandleTask("b", noop),
		bus.DeclareEvent("ev"), bus.Subscribe("ev", "s", noop),
		// Declared but without a handler: not a consumer, must not count.
		bus.DeclareTask("producer-only", WithConcurrency(1000)),
	} {
		if step != nil {
			t.Fatal(step)
		}
	}
	return bus, backend
}

const (
	defaultSlots = 10 + 20
	// a + ev/s use defaults, b uses 5 slots x 1000 bytes.
	inflightPlan = 2*defaultSlots*DefaultMaxPayloadBytes + 5*1000
)

func TestInflightBytesPlan(t *testing.T) {
	for _, tt := range []struct {
		name    string
		max     int64
		wantErr bool
	}{
		{"unlimited", 0, false},
		{"exactly the plan", inflightPlan, false},
		{"one byte short", inflightPlan - 1, true},
		{"far below", 1, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			bus, backend := inflightBus(t, tt.max)
			err := bus.Start(context.Background())
			if tt.wantErr {
				if !errors.Is(err, ErrInvalidConfig) {
					t.Fatalf("Start = %v, want ErrInvalidConfig", err)
				}
				if backend.provisions.Load() != 0 {
					t.Fatal("provisioned before the plan check failed")
				}
				return
			}
			if err != nil {
				t.Fatalf("Start = %v", err)
			}
		})
	}
}

func TestInflightBytesErrorBreakdown(t *testing.T) {
	bus, _ := inflightBus(t, 1)
	err := bus.Start(context.Background())
	if err == nil {
		t.Fatal("Start succeeded")
	}
	msg := err.Error()
	for _, want := range []string{
		"inflight plan 62919560 bytes exceeds MaxInflightBytes 1",
		"task a: 30 slots x 1048576 bytes = 31457280",
		"event ev/s: 30 slots x 1048576 bytes = 31457280",
		"task b: 5 slots x 1000 bytes = 5000",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("error %q lacks %q", msg, want)
		}
	}
	if strings.Contains(msg, "producer-only") {
		t.Errorf("a task without a handler was counted: %q", msg)
	}
}

func TestInflightBytesSaturates(t *testing.T) {
	if got := mulSat(math.MaxInt64, 2); got != math.MaxInt64 {
		t.Fatalf("mulSat = %d", got)
	}
	if got := addSat(math.MaxInt64, 1); got != math.MaxInt64 {
		t.Fatalf("addSat = %d", got)
	}
	backend := &lifecycleTransport{}
	cfg := DefaultConfig()
	cfg.MaxInflightBytes = math.MaxInt64 - 1
	bus, err := Open(cfg, WithTransport(backend))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bus.Close(context.Background()) })
	if err := bus.DeclareTask("big", WithConcurrency(math.MaxInt32), WithPrefetch(math.MaxInt32), WithMaxPayloadBytes(math.MaxInt)); err != nil {
		t.Fatal(err)
	}
	if err := bus.HandleTask("big", noop); err != nil {
		t.Fatal(err)
	}
	if err := bus.Start(context.Background()); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("overflowing plan passed the check: %v", err)
	}
}

func TestConfigRejectsNegativeInflightBytes(t *testing.T) {
	cfg := DefaultConfig()
	cfg.MaxInflightBytes = -1
	if err := cfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Validate = %v", err)
	}
}
