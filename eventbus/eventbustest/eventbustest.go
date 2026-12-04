// Package eventbustest provides an in-memory EventBus and small assertion
// helpers so application tests do not need to hand-roll a Bus mock.
//
// The bus is the real engine running on the memory driver, so retries,
// dead-lettering and settlement behave as in production. It is process-local
// and not durable; do not use it to test broker-specific behavior.
package eventbustest

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
	"github.com/thanhbvha/go-common/v2/eventbus/driver/memory"
)

// DefaultTimeout bounds every wait helper unless the caller passes its own.
const DefaultTimeout = 5 * time.Second

// New opens a bus on a fresh memory transport and closes it when the test ends.
// cfgFns adjust eventbus.DefaultConfig before Open. Declare topologies and
// handlers, then call Start.
func New(t testing.TB, cfgFns ...func(*eventbus.Config)) eventbus.Bus {
	t.Helper()
	cfg := eventbus.DefaultConfig()
	for _, fn := range cfgFns {
		fn(&cfg)
	}
	b, err := eventbus.Open(cfg, eventbus.WithTransport(memory.New()))
	if err != nil {
		t.Fatalf("eventbustest: open bus: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), DefaultTimeout)
		defer cancel()
		if err := b.Close(ctx); err != nil && err != eventbus.ErrBusClosed {
			t.Errorf("eventbustest: close bus: %v", err)
		}
	})
	return b
}

// Start starts the bus and fails the test on error.
func Start(t testing.TB, b eventbus.Lifecycle) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), DefaultTimeout)
	defer cancel()
	if err := b.Start(ctx); err != nil {
		t.Fatalf("eventbustest: start bus: %v", err)
	}
}

// Received is one handler invocation seen by a Recorder.
type Received[T any] struct {
	JobID   string
	Type    string
	Attempt int
	Payload T
}

// Recorder is a handler that records every delivery it sees. Use Handler as the
// eventbus.Handler for a task or subscriber.
type Recorder[T any] struct {
	// Err, when set before deliveries start, is returned from every call to
	// make the engine retry or dead-letter. Leave nil to ack.
	Err error

	mu   sync.Mutex
	got  []Received[T]
	wake chan struct{}
}

// NewRecorder returns an empty Recorder.
func NewRecorder[T any]() *Recorder[T] {
	return &Recorder[T]{wake: make(chan struct{}, 1)}
}

// Handler returns the eventbus.Handler to register.
func (r *Recorder[T]) Handler() eventbus.Handler {
	return func(_ context.Context, job eventbus.Job) error {
		var p T
		if err := job.Decode(&p); err != nil {
			return eventbus.MarkPermanent(err)
		}
		r.mu.Lock()
		r.got = append(r.got, Received[T]{JobID: job.ID(), Type: job.Type(), Attempt: job.Attempt(), Payload: p})
		r.mu.Unlock()
		select {
		case r.wake <- struct{}{}:
		default:
		}
		return r.Err
	}
}

// All returns a copy of every delivery recorded so far, in arrival order.
func (r *Recorder[T]) All() []Received[T] {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]Received[T](nil), r.got...)
}

// Wait blocks until at least n deliveries were recorded and returns them. It
// fails the test after DefaultTimeout.
func (r *Recorder[T]) Wait(t testing.TB, n int) []Received[T] {
	t.Helper()
	return r.WaitWithin(t, n, DefaultTimeout)
}

// WaitWithin is Wait with an explicit timeout.
func (r *Recorder[T]) WaitWithin(t testing.TB, n int, timeout time.Duration) []Received[T] {
	t.Helper()
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		if got := r.All(); len(got) >= n {
			return got
		}
		select {
		case <-r.wake:
		case <-deadline.C:
			t.Fatalf("eventbustest: got %d deliveries, want at least %d after %v", len(r.All()), n, timeout)
			return nil
		}
	}
}

// AssertNone fails the test if a delivery arrives within d of the call.
// Deliveries recorded before the call are ignored, so it composes with Wait.
// It always waits the full d (a stale wake token must not end the window), and
// can only show that none arrived in the window, not that none ever will.
func (r *Recorder[T]) AssertNone(t testing.TB, d time.Duration) {
	t.Helper()
	before := len(r.All())
	time.Sleep(d)
	if got := r.All(); len(got) > before {
		t.Fatalf("eventbustest: expected no new deliveries, got %d: %+v", len(got)-before, got[before:])
	}
}
