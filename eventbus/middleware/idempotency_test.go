package middleware_test

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
	"github.com/thanhbvha/go-common/v2/eventbus/eventbustest"
	"github.com/thanhbvha/go-common/v2/eventbus/middleware"
)

// Every test drives deliveries through the real engine on the memory driver:
// eventbus.Job has no exported constructor, and the engine is what decides how
// each returned error is settled (ack, retry, dead-letter).

// scriptStore is an in-memory IdempotencyStore that records calls, can script the
// answers of Begin, and can inject errors. It has no lease expiry (see the
// interface doc).
type scriptStore struct {
	mu       sync.Mutex
	state    map[string]middleware.State
	calls    []string
	script   []middleware.State // consumed by Begin before falling back to real state
	beginErr error
	compErr  error
	ctxErrs  []error // ctx.Err() seen by Complete/Abort
}

func newStore() *scriptStore { return &scriptStore{state: map[string]middleware.State{}} }

func (s *scriptStore) Begin(_ context.Context, key string) (middleware.State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, "begin")
	if s.beginErr != nil {
		return 0, s.beginErr
	}
	if len(s.script) > 0 {
		st := s.script[0]
		s.script = s.script[1:]
		if st == middleware.Fresh {
			s.state[key] = middleware.InProgress
		}
		return st, nil
	}
	st := s.state[key]
	if st == middleware.Fresh {
		s.state[key] = middleware.InProgress
	}
	return st, nil
}

func (s *scriptStore) Complete(ctx context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, "complete")
	s.ctxErrs = append(s.ctxErrs, ctx.Err())
	if s.compErr != nil {
		return s.compErr
	}
	s.state[key] = middleware.Done
	return nil
}

func (s *scriptStore) Abort(ctx context.Context, key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, "abort")
	s.ctxErrs = append(s.ctxErrs, ctx.Err())
	delete(s.state, key)
	return nil
}

func (s *scriptStore) count(call string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, c := range s.calls {
		if c == call {
			n++
		}
	}
	return n
}

func (s *scriptStore) callList() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.calls...)
}

func sameCalls(got []string, want ...string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}

// taskBus returns a started bus whose task "t" runs h wrapped by the middleware.
func taskBus(t *testing.T, maxAttempts int, h eventbus.Handler, topo ...eventbus.TaskOption) eventbus.Bus {
	t.Helper()
	b := eventbustest.New(t, func(c *eventbus.Config) {
		c.RetryPolicy = eventbus.ConstantBackoff{Delay: time.Millisecond}
	})
	opts := append([]eventbus.TaskOption{eventbus.WithMaxAttempts(maxAttempts)}, topo...)
	if err := b.DeclareTask("t", opts...); err != nil {
		t.Fatal(err)
	}
	if err := b.HandleTask("t", h); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, b)
	return b
}

func enqueue(t *testing.T, b eventbus.Publisher, opts ...eventbus.JobOption) {
	t.Helper()
	if err := b.Enqueue(context.Background(), "t", 1, opts...); err != nil {
		t.Fatal(err)
	}
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(eventbustest.DefaultTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond)
	}
}

// waitDrained waits until nothing is pending, delayed or in flight. It requires
// two consecutive empty reads so a message between settle and redelivery is not
// mistaken for done.
func waitDrained(t *testing.T, b eventbus.Admin) {
	t.Helper()
	empty := 0
	waitFor(t, "queue to drain", func() bool {
		st, err := b.TopologyStats(context.Background(), eventbus.TaskRef("t"))
		if err == nil && st.Pending == 0 && st.Delayed == 0 && st.InFlight == 0 {
			empty++
		} else {
			empty = 0
		}
		return empty >= 3
	})
}

func waitDead(t *testing.T, b eventbus.Admin, want int64) {
	t.Helper()
	waitFor(t, "dead letters", func() bool {
		n, err := b.CountDeadLetters(context.Background(), eventbus.TaskRef("t"))
		return err == nil && n == want
	})
}

func idem(store middleware.IdempotencyStore, run func() error, opts ...middleware.Option) eventbus.Handler {
	return eventbus.Handle(func(context.Context, eventbus.Job, int) error { return run() }, middleware.Idempotency(store, opts...))
}

func TestSecondDeliveryOfSameMessageSkipsHandler(t *testing.T) {
	store := newStore()
	var runs atomic.Int32
	b := taskBus(t, 3, idem(store, func() error { runs.Add(1); return nil }))

	// The same logical message published twice: the producer-retry case. The two
	// deliveries can overlap: the second may see InProgress, be retried, and only
	// then see Done, so the number of Begin calls is not fixed. What is fixed is
	// that the handler runs once and the queue drains.
	enqueue(t, b, eventbus.WithMessageID("m-1"))
	enqueue(t, b, eventbus.WithMessageID("m-1"))
	waitDrained(t, b)

	if got := runs.Load(); got != 1 {
		t.Fatalf("handler ran %d times for one message ID, want 1 (calls=%v)", got, store.callList())
	}
	if store.count("complete") != 1 || store.count("abort") != 0 {
		t.Fatalf("calls = %v, want exactly one complete and no abort", store.callList())
	}
}

// outcomeMetrics records the engine's per-delivery outcome so a duplicate can be
// told apart from a success (both are acked).
type outcomeMetrics struct {
	mu       sync.Mutex
	outcomes []string
}

func (*outcomeMetrics) IncEnqueue(string, string)       {}
func (*outcomeMetrics) IncDequeue(string)               {}
func (*outcomeMetrics) IncComplete(string, string)      {}
func (*outcomeMetrics) ObserveDuration(string, float64) {}
func (m *outcomeMetrics) ObserveOutcome(_, outcome string) {
	m.mu.Lock()
	m.outcomes = append(m.outcomes, outcome)
	m.mu.Unlock()
}
func (m *outcomeMetrics) list() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.outcomes...)
}

func TestDuplicateIsReportedAsSkipOutcome(t *testing.T) {
	store := newStore()
	store.script = []middleware.State{middleware.Done}
	metrics := &outcomeMetrics{}
	b := eventbustest.New(t, func(c *eventbus.Config) { c.Metrics = metrics })
	if err := b.DeclareTask("t"); err != nil {
		t.Fatal(err)
	}
	var runs atomic.Int32
	if err := b.HandleTask("t", idem(store, func() error { runs.Add(1); return nil })); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, b)
	enqueue(t, b)
	waitFor(t, "an outcome", func() bool { return len(metrics.list()) == 1 })
	if got := metrics.list(); got[0] != eventbus.OutcomeSkip || runs.Load() != 0 {
		t.Fatalf("outcomes=%v runs=%d, want [skip] and no handler run", got, runs.Load())
	}
}

// Two task types that share a store and a message ID are different jobs.
func TestJobTypeIsPartOfTheKey(t *testing.T) {
	store := newStore()
	b := eventbustest.New(t)
	var a, c atomic.Int32
	for name, n := range map[string]*atomic.Int32{"ta": &a, "tb": &c} {
		if err := b.DeclareTask(name); err != nil {
			t.Fatal(err)
		}
		if err := b.HandleTask(name, idem(store, func() error { n.Add(1); return nil })); err != nil {
			t.Fatal(err)
		}
	}
	eventbustest.Start(t, b)
	for _, name := range []string{"ta", "tb"} {
		if err := b.Enqueue(context.Background(), name, 1, eventbus.WithMessageID("same")); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, "both complete", func() bool { return store.count("complete") == 2 })
	if a.Load() != 1 || c.Load() != 1 {
		t.Fatalf("ta ran %d, tb ran %d, want 1 each", a.Load(), c.Load())
	}
}

// A store that returns a State this package does not know must not let the
// handler run: an unknown answer is not permission to apply the effect.
func TestUnknownStateDoesNotRunHandler(t *testing.T) {
	store := newStore()
	store.script = []middleware.State{middleware.State(99)}
	var runs atomic.Int32
	b := taskBus(t, 1, idem(store, func() error { runs.Add(1); return nil }))
	enqueue(t, b)
	waitDead(t, b, 1)
	if runs.Load() != 0 {
		t.Fatalf("handler ran %d times on an unknown state", runs.Load())
	}
}

func TestDistinctMessagesBothRun(t *testing.T) {
	store := newStore()
	var runs atomic.Int32
	b := taskBus(t, 3, idem(store, func() error { runs.Add(1); return nil }))
	enqueue(t, b, eventbus.WithMessageID("a"))
	enqueue(t, b, eventbus.WithMessageID("b"))
	waitFor(t, "two runs", func() bool { return runs.Load() == 2 })
}

func TestHandlerErrorAbortsSoRetryRuns(t *testing.T) {
	store := newStore()
	var runs atomic.Int32
	b := taskBus(t, 3, idem(store, func() error {
		if runs.Add(1) == 1 {
			return errors.New("transient")
		}
		return nil
	}))
	enqueue(t, b)
	waitFor(t, "second run", func() bool { return runs.Load() == 2 })
	waitFor(t, "complete", func() bool { return store.count("complete") == 1 })
	if calls := store.callList(); !sameCalls(calls, "begin", "abort", "begin", "complete") {
		t.Fatalf("store calls = %v, want begin abort begin complete", calls)
	}
}

func TestPermanentErrorAbortsSoRedriveCanRun(t *testing.T) {
	store := newStore()
	b := taskBus(t, 3, idem(store, func() error { return eventbus.MarkPermanent(errors.New("bad")) }))
	enqueue(t, b)
	waitDead(t, b, 1)
	if calls := store.callList(); !sameCalls(calls, "begin", "abort") {
		t.Fatalf("store calls = %v, want begin abort (claim released for a redrive)", calls)
	}
}

func TestHandlerSkipCompletes(t *testing.T) {
	store := newStore()
	b := taskBus(t, 3, idem(store, func() error { return eventbus.MarkSkip("nothing to do") }))
	enqueue(t, b)
	waitFor(t, "complete", func() bool { return store.count("complete") == 1 })
	if calls := store.callList(); !sameCalls(calls, "begin", "complete") {
		t.Fatalf("store calls = %v, want begin complete", calls)
	}
}

func TestInProgressIsRetriedWithoutRunning(t *testing.T) {
	store := newStore()
	store.script = []middleware.State{middleware.InProgress} // first Begin: held by someone else
	var runs atomic.Int32
	b := taskBus(t, 3, idem(store, func() error { runs.Add(1); return nil }))
	enqueue(t, b)

	waitFor(t, "complete", func() bool { return store.count("complete") == 1 })
	if got := runs.Load(); got != 1 {
		t.Fatalf("handler ran %d times, want exactly 1 (not on the InProgress attempt)", got)
	}
	if calls := store.callList(); !sameCalls(calls, "begin", "begin", "complete") {
		t.Fatalf("store calls = %v, want begin begin complete", calls)
	}
}

func TestInProgressExhaustsAttemptsToDLQ(t *testing.T) {
	store := newStore()
	store.script = []middleware.State{middleware.InProgress, middleware.InProgress}
	var runs atomic.Int32
	b := taskBus(t, 2, idem(store, func() error { runs.Add(1); return nil }))
	enqueue(t, b)
	waitDead(t, b, 1)
	if runs.Load() != 0 {
		t.Fatalf("handler ran %d times while the key stayed in progress", runs.Load())
	}
}

func TestStoreBeginErrorDoesNotRunHandlerAndIsRetried(t *testing.T) {
	store := newStore()
	store.beginErr = errors.New("redis down")
	var runs atomic.Int32
	b := taskBus(t, 2, idem(store, func() error { runs.Add(1); return nil }))
	enqueue(t, b)
	waitDead(t, b, 1) // both attempts failed at Begin, then dead-lettered
	if runs.Load() != 0 {
		t.Fatalf("handler ran %d times with the store down", runs.Load())
	}
	if got := store.count("begin"); got != 2 {
		t.Fatalf("begin called %d times, want 2 (the message was retried)", got)
	}
}

// If Complete fails the effect is applied but unrecorded. The message must be
// retried (not acked) whatever the handler returned, including a skip.
func TestCompleteFailureRetriesInsteadOfAcking(t *testing.T) {
	for name, handlerErr := range map[string]error{"nil": nil, "skip": eventbus.MarkSkip("x")} {
		t.Run(name, func(t *testing.T) {
			store := newStore()
			store.compErr = errors.New("write failed")
			b := taskBus(t, 2, idem(store, func() error { return handlerErr }))
			enqueue(t, b)
			// Acked would mean one begin; a retry means a second begin follows.
			waitFor(t, "retry after failed complete", func() bool { return store.count("begin") >= 2 })
			waitDead(t, b, 1)
		})
	}
}

func TestPanicAbortsClaimAndEngineRecovers(t *testing.T) {
	store := newStore()
	b := taskBus(t, 1, idem(store, func() error { panic("boom") }))
	enqueue(t, b)
	waitDead(t, b, 1) // the engine still saw the panic and dead-lettered
	if calls := store.callList(); !sameCalls(calls, "begin", "abort") {
		t.Fatalf("store calls = %v, want begin abort", calls)
	}
}

// A handler that timed out has a canceled ctx; Complete/Abort must still get a
// live one or the claim is never released.
func TestReleaseUsesDetachedContextAfterTimeout(t *testing.T) {
	store := newStore()
	b := taskBus(t, 1, eventbus.Handle(func(ctx context.Context, _ eventbus.Job, _ int) error {
		<-ctx.Done() // wait for the process timeout
		return ctx.Err()
	}, middleware.Idempotency(store)), eventbus.WithProcessTimeout(30*time.Millisecond))
	enqueue(t, b)

	waitFor(t, "abort", func() bool { return store.count("abort") == 1 })
	store.mu.Lock()
	defer store.mu.Unlock()
	if len(store.ctxErrs) != 1 || store.ctxErrs[0] != nil {
		t.Fatalf("release saw ctx errors %v, want one live (nil) context", store.ctxErrs)
	}
}

// Every group of an event gets the same job ID, so groups sharing a store need
// distinct scopes; without one the first group suppresses the rest.
func TestScopeSeparatesSubscriberGroups(t *testing.T) {
	run := func(t *testing.T, scopes [2]string) (audit, notify int32) {
		store := newStore()
		var a, n atomic.Int32
		b := eventbustest.New(t)
		if err := b.DeclareEvent("ev"); err != nil {
			t.Fatal(err)
		}
		mk := func(c *atomic.Int32, scope string) eventbus.Handler {
			var opts []middleware.Option
			if scope != "" {
				opts = append(opts, middleware.WithScope(scope))
			}
			return idem(store, func() error { c.Add(1); return nil }, opts...)
		}
		if err := b.Subscribe("ev", "audit", mk(&a, scopes[0])); err != nil {
			t.Fatal(err)
		}
		if err := b.Subscribe("ev", "notify", mk(&n, scopes[1])); err != nil {
			t.Fatal(err)
		}
		eventbustest.Start(t, b)
		if err := b.Publish(context.Background(), "ev", 1); err != nil {
			t.Fatal(err)
		}
		waitFor(t, "both groups settled", func() bool { return store.count("begin") == 2 })
		waitFor(t, "completes", func() bool { return store.count("complete")+store.count("abort") >= 1 })
		time.Sleep(50 * time.Millisecond) // let the second group finish
		return a.Load(), n.Load()
	}

	t.Run("scoped", func(t *testing.T) {
		if a, n := run(t, [2]string{"audit", "notify"}); a != 1 || n != 1 {
			t.Fatalf("audit=%d notify=%d, want both groups to run once", a, n)
		}
	})
	t.Run("shared key suppresses one group", func(t *testing.T) {
		if a, n := run(t, [2]string{}); a+n != 1 {
			t.Fatalf("audit=%d notify=%d, want exactly one group to run without scopes", a, n)
		}
	})
}

func TestNilStoreIsRejectedByHandle(t *testing.T) {
	if mw := middleware.Idempotency(nil); mw != nil {
		t.Fatal("nil store must give a nil Middleware")
	}
	if h := eventbus.Handle(func(context.Context, eventbus.Job, int) error { return nil }, middleware.Idempotency(nil)); h != nil {
		t.Fatal("Handle must reject a nil middleware")
	}
}
