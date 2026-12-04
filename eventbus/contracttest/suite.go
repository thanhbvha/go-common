// Package contracttest provides reusable behavioral checks for the public
// EventBus contract over real transports.
package contracttest

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime/pprof"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// Harness adapts a real transport to the Bus-level contract suite.
type Harness struct {
	New                        func(*testing.T) transport.Transport
	Topology                   func(testName string, kind transport.TopologyKind) transport.Topology
	DispatchDue                func(context.Context, transport.Transport, transport.Topology, time.Time) (int64, error)
	PrepareUnsettledRedelivery func(*testing.T, transport.Topology)
	DurableRedelivery          bool
	// DLQRequeuePrefixOnly is true for an append-only DLQ (Kafka) whose Requeue
	// accepts only the complete oldest prefix of each partition.
	DLQRequeuePrefixOnly bool
	// SharedBroker is true when two New transports see the same broker state.
	SharedBroker             bool
	RepeatedReconnect        bool
	ReconnectSessionLifetime time.Duration
	ReceiveWithin            time.Duration
}

// Run executes handler classification and shutdown scenarios through the
// public Bus while using harness hooks only for broker clock/control surfaces.
func Run(t *testing.T, h Harness) {
	t.Helper()
	if h.New == nil || h.Topology == nil || h.DispatchDue == nil {
		t.Fatal("eventbus contracttest: incomplete harness")
	}
	if h.ReceiveWithin <= 0 {
		h.ReceiveWithin = 5 * time.Second
	}

	t.Run("handler_retry_exact_max_attempts_and_final_dlq", func(t *testing.T) {
		attempts := make(chan int, 3)
		tr, bus, topo := newTaskBus(t, h, eventbus.DefaultConfig(), eventbus.WithMaxAttempts(3), func(_ context.Context, job eventbus.Job) error {
			attempts <- job.Attempt()
			return errors.New("synthetic retry")
		})
		start(t, bus)
		mustEnqueue(t, bus, topo.JobType)
		for want := 1; want <= 3; want++ {
			if got := receive(t, attempts, h.ReceiveWithin); got != want {
				t.Fatalf("handler attempt = %d, want %d", got, want)
			}
			if want < 3 {
				waitStats(t, bus, topo, h.ReceiveWithin, func(stats transport.TopologyStats) bool { return stats.Delayed == 1 })
				dispatch(t, h, tr, topo, time.Now().Add(24*time.Hour), 1)
			}
		}
		record := waitDLQ(t, bus, topo, h.ReceiveWithin)
		if record.Reason != "max_attempts_exceeded" || record.Attempts != 3 {
			t.Fatalf("dead letter = %+v", record)
		}
		drain(t, bus, h.ReceiveWithin)
	})

	t.Run("explicit_retry_after", func(t *testing.T) {
		calls := make(chan int, 2)
		tr, bus, topo := newTaskBus(t, h, eventbus.DefaultConfig(), eventbus.WithMaxAttempts(2), func(_ context.Context, job eventbus.Job) error {
			calls <- job.Attempt()
			if job.Attempt() == 1 {
				return eventbus.MarkRetryAfter(errors.New("synthetic retry after"), time.Hour)
			}
			return nil
		})
		start(t, bus)
		mustEnqueue(t, bus, topo.JobType)
		if got := receive(t, calls, h.ReceiveWithin); got != 1 {
			t.Fatalf("first attempt = %d", got)
		}
		waitStats(t, bus, topo, h.ReceiveWithin, func(stats transport.TopologyStats) bool { return stats.Delayed == 1 })
		dispatch(t, h, tr, topo, time.Now().Add(30*time.Minute), 0)
		dispatch(t, h, tr, topo, time.Now().Add(2*time.Hour), 1)
		if got := receive(t, calls, h.ReceiveWithin); got != 2 {
			t.Fatalf("retry attempt = %d", got)
		}
		waitStats(t, bus, topo, h.ReceiveWithin, settled)
		drain(t, bus, h.ReceiveWithin)
	})

	t.Run("permanent_error_directly_to_dlq", func(t *testing.T) {
		var calls atomic.Int32
		_, bus, topo := newTaskBus(t, h, eventbus.DefaultConfig(), eventbus.WithMaxAttempts(3), func(context.Context, eventbus.Job) error {
			calls.Add(1)
			return eventbus.MarkPermanent(errors.New("synthetic permanent"))
		})
		start(t, bus)
		mustEnqueue(t, bus, topo.JobType)
		record := waitDLQ(t, bus, topo, h.ReceiveWithin)
		if calls.Load() != 1 || record.Reason != "permanent_error" || record.Attempts != 1 {
			t.Fatalf("calls = %d, dead letter = %+v", calls.Load(), record)
		}
		drain(t, bus, h.ReceiveWithin)
	})

	t.Run("panic_recovery_and_worker_survival", func(t *testing.T) {
		calls := make(chan string, 3)
		tr, bus, topo := newTaskBus(t, h, eventbus.DefaultConfig(), eventbus.WithMaxAttempts(2), func(_ context.Context, job eventbus.Job) error {
			var value string
			if err := job.Decode(&value); err != nil {
				return err
			}
			calls <- fmt.Sprintf("%s:%d", value, job.Attempt())
			if value == "panic" && job.Attempt() == 1 {
				panic("synthetic")
			}
			return nil
		})
		start(t, bus)
		if err := bus.Enqueue(context.Background(), topo.JobType, "panic"); err != nil {
			t.Fatal(err)
		}
		if err := bus.Enqueue(context.Background(), topo.JobType, "survivor"); err != nil {
			t.Fatal(err)
		}
		seen := map[string]bool{}
		for len(seen) < 2 {
			seen[receive(t, calls, h.ReceiveWithin)] = true
		}
		if !seen["panic:1"] || !seen["survivor:1"] {
			t.Fatalf("initial calls = %v", seen)
		}
		waitStats(t, bus, topo, h.ReceiveWithin, func(stats transport.TopologyStats) bool { return stats.Delayed == 1 })
		dispatch(t, h, tr, topo, time.Now().Add(24*time.Hour), 1)
		if got := receive(t, calls, h.ReceiveWithin); got != "panic:2" {
			t.Fatalf("panic retry = %q", got)
		}
		waitStats(t, bus, topo, h.ReceiveWithin, settled)
		drain(t, bus, h.ReceiveWithin)
	})

	t.Run("handler_timeout_retries_then_dlq", func(t *testing.T) {
		cfg := eventbus.DefaultConfig()
		cfg.ProcessTimeout = 25 * time.Millisecond
		calls := make(chan int, 2)
		tr, bus, topo := newTaskBus(t, h, cfg, eventbus.WithMaxAttempts(2), func(ctx context.Context, job eventbus.Job) error {
			calls <- job.Attempt()
			<-ctx.Done()
			return nil
		})
		start(t, bus)
		mustEnqueue(t, bus, topo.JobType)
		if got := receive(t, calls, h.ReceiveWithin); got != 1 {
			t.Fatalf("first attempt = %d", got)
		}
		waitStats(t, bus, topo, h.ReceiveWithin, func(stats transport.TopologyStats) bool { return stats.Delayed == 1 })
		dispatch(t, h, tr, topo, time.Now().Add(24*time.Hour), 1)
		if got := receive(t, calls, h.ReceiveWithin); got != 2 {
			t.Fatalf("second attempt = %d", got)
		}
		record := waitDLQ(t, bus, topo, h.ReceiveWithin)
		if record.Reason != "max_attempts_exceeded" || record.Attempts != 2 {
			t.Fatalf("dead letter = %+v", record)
		}
		if record.LastError != "handler_returned_after_deadline" {
			t.Fatalf("dead letter error code = %q", record.LastError)
		}
		drain(t, bus, h.ReceiveWithin)
	})

	t.Run("handler_skip_after_timeout_acks", func(t *testing.T) {
		calls := make(chan int, 3)
		_, bus, topo := newTaskBus(t, h, timeoutConfig(), eventbus.WithMaxAttempts(3), func(ctx context.Context, job eventbus.Job) error {
			calls <- job.Attempt()
			<-ctx.Done()
			return eventbus.MarkSkip("after deadline")
		})
		start(t, bus)
		mustEnqueue(t, bus, topo.JobType)
		if got := receive(t, calls, h.ReceiveWithin); got != 1 {
			t.Fatalf("first attempt = %d", got)
		}
		waitStats(t, bus, topo, h.ReceiveWithin, settled)
		expectNoCall(t, calls)
		if count, err := bus.CountDeadLetters(context.Background(), eventbus.TaskRef(topo.JobType)); err != nil || count != 0 {
			t.Fatalf("dead letters = %d, %v", count, err)
		}
		drain(t, bus, h.ReceiveWithin)
	})

	t.Run("handler_permanent_after_timeout_goes_directly_to_dlq", func(t *testing.T) {
		calls := make(chan int, 3)
		_, bus, topo := newTaskBus(t, h, timeoutConfig(), eventbus.WithMaxAttempts(3), func(ctx context.Context, job eventbus.Job) error {
			calls <- job.Attempt()
			<-ctx.Done()
			return eventbus.MarkPermanent(errors.New("synthetic permanent after deadline"))
		})
		start(t, bus)
		mustEnqueue(t, bus, topo.JobType)
		if got := receive(t, calls, h.ReceiveWithin); got != 1 {
			t.Fatalf("first attempt = %d", got)
		}
		record := waitDLQ(t, bus, topo, h.ReceiveWithin)
		if record.Reason != "permanent_error" || record.Attempts != 1 {
			t.Fatalf("dead letter = %+v", record)
		}
		expectNoCall(t, calls)
		drain(t, bus, h.ReceiveWithin)
	})

	t.Run("handler_retry_after_after_timeout_keeps_chosen_delay", func(t *testing.T) {
		calls := make(chan int, 3)
		tr, bus, topo := newTaskBus(t, h, timeoutConfig(), eventbus.WithMaxAttempts(3), func(ctx context.Context, job eventbus.Job) error {
			calls <- job.Attempt()
			if job.Attempt() > 1 {
				return nil
			}
			<-ctx.Done()
			return eventbus.MarkRetryAfter(errors.New("synthetic retry after deadline"), time.Hour)
		})
		start(t, bus)
		mustEnqueue(t, bus, topo.JobType)
		if got := receive(t, calls, h.ReceiveWithin); got != 1 {
			t.Fatalf("first attempt = %d", got)
		}
		waitStats(t, bus, topo, h.ReceiveWithin, func(stats transport.TopologyStats) bool { return stats.Delayed == 1 })
		dispatch(t, h, tr, topo, time.Now().Add(30*time.Minute), 0)
		expectNoCall(t, calls)
		dispatch(t, h, tr, topo, time.Now().Add(2*time.Hour), 1)
		if got := receive(t, calls, h.ReceiveWithin); got != 2 {
			t.Fatalf("retry attempt = %d", got)
		}
		waitStats(t, bus, topo, h.ReceiveWithin, settled)
		drain(t, bus, h.ReceiveWithin)
	})

	for _, malformed := range []struct {
		name, reason string
		payload      func(transport.Topology) []byte
	}{
		{name: "malformed", reason: "decode_error", payload: func(transport.Topology) []byte { return []byte("{") }},
		{name: "wrong_route", reason: "topology_type_mismatch", payload: wrongRouteEnvelope},
	} {
		t.Run(malformed.name+"_envelope_suppresses_handler_and_has_stable_dlq_reason", func(t *testing.T) {
			var calls atomic.Int32
			tr, bus, topo := newTaskBus(t, h, eventbus.DefaultConfig(), nil, func(context.Context, eventbus.Job) error {
				calls.Add(1)
				return nil
			})
			start(t, bus)
			if err := tr.Publish(context.Background(), topo, transport.Message{ID: "contract-raw", Payload: malformed.payload(topo)}); err != nil {
				t.Fatal(err)
			}
			record := waitDLQ(t, bus, topo, h.ReceiveWithin)
			if calls.Load() != 0 || record.Reason != malformed.reason {
				t.Fatalf("handler calls = %d, dead letter = %+v", calls.Load(), record)
			}
			drain(t, bus, h.ReceiveWithin)
		})
	}

	t.Run("graceful_drain_waits_and_acks_in_flight", func(t *testing.T) {
		entered := make(chan struct{})
		release := make(chan struct{})
		_, bus, topo := newTaskBus(t, h, eventbus.DefaultConfig(), nil, func(context.Context, eventbus.Job) error {
			close(entered)
			<-release
			return nil
		})
		start(t, bus)
		mustEnqueue(t, bus, topo.JobType)
		receive(t, entered, h.ReceiveWithin)
		result := make(chan error, 1)
		ctx, cancel := context.WithTimeout(context.Background(), h.ReceiveWithin)
		defer cancel()
		go func() { result <- bus.Drain(ctx) }()
		select {
		case err := <-result:
			t.Fatalf("Drain returned before handler release: %v", err)
		default:
		}
		close(release)
		if err := receive(t, result, h.ReceiveWithin); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("forced_deadline_redelivers_unsettled_source", func(t *testing.T) {
		if !h.DurableRedelivery || h.PrepareUnsettledRedelivery == nil {
			t.Skip("harness has no deterministic durable-redelivery control")
		}
		entered := make(chan struct{})
		_, bus, topo := newTaskBus(t, h, eventbus.DefaultConfig(), nil, func(ctx context.Context, _ eventbus.Job) error {
			close(entered)
			<-ctx.Done()
			return ctx.Err()
		})
		start(t, bus)
		mustEnqueue(t, bus, topo.JobType)
		receive(t, entered, h.ReceiveWithin)
		ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
		err := bus.Drain(ctx)
		cancel()
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Drain = %v, want deadline exceeded", err)
		}
		h.PrepareUnsettledRedelivery(t, topo)

		attempts := make(chan int, 1)
		second := h.New(t)
		next, err := openTaskBus(second, topo, eventbus.DefaultConfig(), nil, func(_ context.Context, job eventbus.Job) error {
			attempts <- job.Attempt()
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		registerCleanup(t, next, h.ReceiveWithin)
		start(t, next)
		if got := receive(t, attempts, h.ReceiveWithin); got < 1 {
			t.Fatalf("redelivered handler attempt = %d, want a valid attempt", got)
		}
		waitStats(t, next, topo, h.ReceiveWithin, settled)
		drain(t, next, h.ReceiveWithin)
	})

	t.Run("repeated_reconnect_joins_sessions_without_goroutine_growth", func(t *testing.T) {
		if !h.RepeatedReconnect {
			t.Skip("harness has no reconnect-capable durable session")
		}
		const reconnects = 5
		lifetime := h.ReconnectSessionLifetime
		if lifetime <= 0 {
			lifetime = 25 * time.Millisecond
		}
		backend := &reconnectTransport{
			Transport: h.New(t), forced: reconnects, lifetime: lifetime,
			completed: make(chan int, reconnects),
			label:     fmt.Sprintf("reconnect-%d", time.Now().UnixNano()),
		}
		topo := h.Topology(t.Name(), transport.TaskTopology)
		handled := make(chan struct{}, 1)
		bus, err := openTaskBus(backend, topo, eventbus.DefaultConfig(), nil, func(context.Context, eventbus.Job) error {
			handled <- struct{}{}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		registerCleanup(t, bus, h.ReceiveWithin)
		start(t, bus)
		for want := 1; want <= reconnects; want++ {
			if got := receive(t, backend.completed, h.ReceiveWithin); got != want {
				t.Fatalf("completed reconnect sessions = %d, want %d", got, want)
			}
		}
		if backend.maxActive.Load() != 1 {
			t.Fatalf("overlapping consume sessions = %d, want 1", backend.maxActive.Load())
		}
		mustEnqueue(t, bus, topo.JobType)
		receive(t, handled, h.ReceiveWithin)
		drain(t, bus, h.ReceiveWithin)
		if backend.active.Load() != 0 {
			t.Fatalf("consume sessions still active after drain: %d", backend.active.Load())
		}
		if backend.maxActive.Load() != 1 {
			t.Fatalf("overlapping consume sessions = %d, want 1", backend.maxActive.Load())
		}
		cleanup, cancel := context.WithTimeout(context.Background(), h.ReceiveWithin)
		defer cancel()
		if err := waitSessionGoroutines(cleanup, backend.label); err != nil {
			t.Fatal(err)
		}
	})

	// HealthReporter: Status/Ready contract
	t.Run("health_reporter_status_running_and_ready", func(t *testing.T) {
		received := make(chan struct{}, 1)
		_, bus, topo := newTaskBus(t, h, eventbus.DefaultConfig(), nil, func(_ context.Context, _ eventbus.Job) error {
			select {
			case received <- struct{}{}:
			default:
			}
			return nil
		})
		start(t, bus)
		mustEnqueue(t, bus, topo.JobType)
		// Wait for handler to be called so the consumer is definitely running.
		select {
		case <-received:
		case <-time.After(h.ReceiveWithin):
			t.Fatal("timed out waiting for handler to run")
		}
		// Give state machine time to reflect running state.
		time.Sleep(20 * time.Millisecond)

		statuses, err := eventbus.StatusOf(bus)
		if err != nil {
			t.Fatalf("StatusOf: %v", err)
		}
		if len(statuses) == 0 {
			t.Fatal("want at least one ConsumerStatus, got none")
		}
		found := false
		for _, s := range statuses {
			if s.Name == topo.JobType {
				found = true
				if s.State != eventbus.ConsumerRunning && s.State != eventbus.ConsumerReconnecting {
					t.Fatalf("consumer %q: want running or reconnecting, got %s", topo.JobType, s.State)
				}
			}
		}
		if !found {
			t.Fatalf("consumer %q not found in Status", topo.JobType)
		}
		// ReadyOf may return nil (running) or a reconnecting error; both are valid
		// depending on timing. What must NOT happen is a stopped_* error.
		if err := eventbus.ReadyOf(bus); err != nil {
			if !strings.Contains(err.Error(), "reconnecting") {
				t.Fatalf("ReadyOf: unexpected error %v", err)
			}
		}
		drain(t, bus, h.ReceiveWithin)
	})

	t.Run("producer_declared_subscriber_group_receives_earlier_event", func(t *testing.T) {
		if !h.SharedBroker {
			t.Skip("transport instances do not share broker state (memory needs a same-process subscriber)")
		}
		topo := h.Topology(t.Name(), transport.EventTopology)
		open := func(tr transport.Transport) eventbus.Bus {
			cfg := eventbus.DefaultConfig()
			cfg.Namespace = topo.Namespace
			bus, err := eventbus.Open(cfg, eventbus.WithTransport(tr))
			if err != nil {
				t.Fatal(err)
			}
			registerCleanup(t, bus, h.ReceiveWithin)
			opts := []eventbus.EventOption{eventbus.WithSubscriberGroups("late")}
			for key, value := range topo.Options {
				opts = append(opts, eventbus.WithOption(key, value))
			}
			if err := bus.DeclareEvent(topo.JobType, opts...); err != nil {
				t.Fatal(err)
			}
			return bus
		}

		// Producer-only process: no handler, yet it provisions group "late".
		producerTransport := h.New(t)
		producer := open(producerTransport)
		start(t, producer)
		if err := producer.Publish(context.Background(), topo.JobType, "before-consumer"); err != nil {
			t.Fatal(err)
		}

		// The group must already exist and hold the event: this is what
		// WithSubscriberGroups provisions; a driver that backfills history
		// would pass without it.
		if reader, ok := producerTransport.(transport.SubscriptionStatsReader); ok {
			// Bounded: Kafka waits for a missing private topic until ctx ends.
			statsCtx, cancel := context.WithTimeout(context.Background(), h.ReceiveWithin)
			defer cancel()
			stats, err := reader.SubscriptionStats(statsCtx, transport.Subscription{Topology: topo, Group: "late"})
			if err != nil {
				t.Fatalf("group %q was not provisioned by the producer: %v", "late", err)
			}
			if stats.Pending != 1 {
				t.Fatalf("group %q pending = %d before any consumer started, want 1", "late", stats.Pending)
			}
		}

		// The consumer process starts only after the event was published.
		got := make(chan string, 1)
		consumer := open(h.New(t))
		if err := consumer.Subscribe(topo.JobType, "late", func(_ context.Context, job eventbus.Job) error {
			var payload string
			if err := job.Decode(&payload); err != nil {
				return err
			}
			select {
			case got <- payload:
			default:
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		start(t, consumer)
		if payload := receive(t, got, h.ReceiveWithin); payload != "before-consumer" {
			t.Fatalf("late subscriber payload = %q", payload)
		}
	})

	// The admin hook gates destructive DLQ operations on every driver,
	// and a confirmed purge only deletes when the count matches.
	t.Run("admin_hook_gates_dlq_purge_and_requeue", func(t *testing.T) {
		var allow atomic.Bool
		cfg := eventbus.DefaultConfig()
		cfg.AdminHook = func(context.Context, eventbus.AdminOp, eventbus.TopologyRef, int) error {
			if allow.Load() {
				return nil
			}
			return errors.New("synthetic denial")
		}
		_, bus, topo := newTaskBus(t, h, cfg, eventbus.WithMaxAttempts(1), func(context.Context, eventbus.Job) error {
			return eventbus.MarkPermanent(errors.New("synthetic permanent"))
		})
		start(t, bus)
		mustEnqueue(t, bus, topo.JobType)
		record := waitDLQ(t, bus, topo, h.ReceiveWithin)
		ref := eventbus.TaskRef(topo.JobType)
		ctx := context.Background()
		count := func() int64 {
			n, err := bus.CountDeadLetters(ctx, ref)
			if err != nil {
				t.Fatal(err)
			}
			return n
		}

		if err := bus.RequeueDeadLetters(ctx, ref, []string{record.ID}); !errors.Is(err, eventbus.ErrAdminDenied) {
			t.Fatalf("denied requeue: %v", err)
		}
		if err := eventbus.PurgeDeadLettersConfirmedOf(bus, ctx, ref, eventbus.PurgeOptions{ConfirmCount: 1}); !errors.Is(err, eventbus.ErrAdminDenied) {
			t.Fatalf("denied confirmed purge: %v", err)
		}
		if err := bus.Pause(ctx, topo.JobType); !errors.Is(err, eventbus.ErrAdminDenied) {
			t.Fatalf("denied pause: %v", err)
		}
		if got := count(); got != 1 {
			t.Fatalf("denied operations changed the DLQ: count = %d", got)
		}

		allow.Store(true)
		if err := eventbus.PurgeDeadLettersConfirmedOf(bus, ctx, ref, eventbus.PurgeOptions{ConfirmCount: 2}); !errors.Is(err, eventbus.ErrPurgeCountMismatch) {
			t.Fatalf("wrong confirm count: %v", err)
		}
		if got := count(); got != 1 {
			t.Fatalf("mismatched purge deleted records: count = %d", got)
		}
		if err := eventbus.PurgeDeadLettersConfirmedOf(bus, ctx, ref, eventbus.PurgeOptions{ConfirmCount: 1}); err != nil {
			t.Fatalf("confirmed purge: %v", err)
		}
		if got := count(); got != 0 {
			t.Fatalf("count after confirmed purge = %d", got)
		}
		drain(t, bus, h.ReceiveWithin)
	})

	// Redrive selects dead letters by filter and requeues them. The
	// matching records are the OLDEST two, so the selection is also a complete
	// logical prefix, which is the only shape a Kafka DLQ can requeue.
	t.Run("redrive_requeues_matching_dead_letters", func(t *testing.T) {
		var mu sync.Mutex
		runs := map[string]int{}
		heal := false
		_, bus, topo := newTaskBus(t, h, eventbus.DefaultConfig(), eventbus.WithMaxAttempts(1), func(_ context.Context, job eventbus.Job) error {
			var name string
			if err := job.Decode(&name); err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			runs[name]++
			if heal {
				return nil
			}
			if strings.HasPrefix(name, "perm") {
				return eventbus.MarkPermanent(errors.New("synthetic permanent"))
			}
			return errors.New("synthetic failure")
		})
		start(t, bus)
		ctx, ref := context.Background(), eventbus.TaskRef(topo.JobType)
		// Sequential, waiting for each record, so DLQ order is the publish order.
		names := []string{"perm-1", "perm-2", "fail-1", "fail-2"}
		for i, name := range names {
			if err := bus.Enqueue(ctx, topo.JobType, name); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(h.ReceiveWithin)
			for {
				if n, err := bus.CountDeadLetters(ctx, ref); err == nil && n == int64(i+1) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("dead letter %d (%s) never arrived", i+1, name)
				}
				time.Sleep(5 * time.Millisecond)
			}
		}

		dry, err := eventbus.RedriveDeadLettersOf(bus, ctx, ref, eventbus.DLQFilter{Reason: "permanent_error", MaxRecords: 10}, eventbus.RedriveOptions{DryRun: true})
		if err != nil {
			t.Fatalf("dry run: %v", err)
		}
		if dry.Selected != 2 || dry.Skipped != 2 || dry.Requeued != 0 || dry.Truncated {
			t.Fatalf("dry run report = %+v, want selected 2 skipped 2", dry)
		}
		if n, _ := bus.CountDeadLetters(ctx, ref); n != 4 {
			t.Fatalf("dry run changed the DLQ: count = %d", n)
		}

		mu.Lock()
		heal = true
		mu.Unlock()
		report, err := eventbus.RedriveDeadLettersOf(bus, ctx, ref, eventbus.DLQFilter{Reason: "permanent_error", MaxRecords: 10}, eventbus.RedriveOptions{})
		if err != nil {
			t.Fatalf("redrive: %v (report %+v)", err, report)
		}
		if report.Selected != 2 || report.Requeued != 2 || report.Failed != 0 {
			t.Fatalf("redrive report = %+v, want selected 2 requeued 2", report)
		}
		deadline := time.Now().Add(h.ReceiveWithin)
		for {
			mu.Lock()
			done := runs["perm-1"] == 2 && runs["perm-2"] == 2
			mu.Unlock()
			if done {
				break
			}
			if time.Now().After(deadline) {
				mu.Lock()
				defer mu.Unlock()
				t.Fatalf("redriven records did not run again: %v", runs)
			}
			time.Sleep(5 * time.Millisecond)
		}
		mu.Lock()
		if runs["fail-1"] != 1 || runs["fail-2"] != 1 {
			t.Fatalf("redrive touched records outside the filter: %v", runs)
		}
		mu.Unlock()
		if n, _ := bus.CountDeadLetters(ctx, ref); n != 2 {
			t.Fatalf("DLQ count after redrive = %d, want the 2 records outside the filter", n)
		}
		drain(t, bus, h.ReceiveWithin)
	})

	// A filter that skips an OLDER record is not a prefix. Drivers that
	// can delete from the middle of the DLQ requeue it; an append-only DLQ
	// rejects the whole batch and leaves everything in place.
	t.Run("redrive_selection_that_skips_older_records", func(t *testing.T) {
		var mu sync.Mutex
		runs := map[string]int{}
		heal := false
		tr, bus, topo := newTaskBus(t, h, eventbus.DefaultConfig(), eventbus.WithMaxAttempts(1), func(_ context.Context, job eventbus.Job) error {
			var name string
			if err := job.Decode(&name); err != nil {
				return err
			}
			mu.Lock()
			defer mu.Unlock()
			runs[name]++
			if heal {
				return nil
			}
			if strings.HasPrefix(name, "perm") {
				return eventbus.MarkPermanent(errors.New("synthetic permanent"))
			}
			return errors.New("synthetic failure")
		})
		start(t, bus)
		ctx, ref := context.Background(), eventbus.TaskRef(topo.JobType)
		// One key keeps all four records in ONE partition of an append-only DLQ
		// (Kafka). Without it the producer spreads them over partitions, where
		// each partition's selected records can form a valid prefix and the
		// rejection this case expects would not happen.
		sameKey := []eventbus.JobOption{eventbus.WithConcurrencyKey("redrive-key")}
		if tr.Capabilities().SupportsBrokerOrdering() {
			sameKey = append(sameKey, eventbus.WithBrokerOrderingKey("redrive-key"))
		}
		// The older records (fail-*) do NOT match the filter below.
		for i, name := range []string{"fail-1", "perm-1", "fail-2", "perm-2"} {
			if err := bus.Enqueue(ctx, topo.JobType, name, sameKey...); err != nil {
				t.Fatal(err)
			}
			deadline := time.Now().Add(h.ReceiveWithin)
			for {
				if n, err := bus.CountDeadLetters(ctx, ref); err == nil && n == int64(i+1) {
					break
				}
				if time.Now().After(deadline) {
					t.Fatalf("dead letter %d (%s) never arrived", i+1, name)
				}
				time.Sleep(5 * time.Millisecond)
			}
		}
		mu.Lock()
		heal = true
		mu.Unlock()

		report, err := eventbus.RedriveDeadLettersOf(bus, ctx, ref, eventbus.DLQFilter{Reason: "permanent_error", MaxRecords: 10}, eventbus.RedriveOptions{})
		if report.Selected != 2 || report.Skipped != 2 {
			t.Fatalf("report = %+v, want selected 2 skipped 2", report)
		}
		if h.DLQRequeuePrefixOnly {
			if err == nil || report.Failed != 2 || report.Requeued != 0 {
				t.Fatalf("append-only DLQ: err = %v, report = %+v, want an error with failed 2 requeued 0", err, report)
			}
			if n, _ := bus.CountDeadLetters(ctx, ref); n != 4 {
				t.Fatalf("rejected redrive changed the DLQ: count = %d, want 4", n)
			}
			time.Sleep(300 * time.Millisecond)
			mu.Lock()
			defer mu.Unlock()
			if runs["perm-1"] != 1 || runs["perm-2"] != 1 {
				t.Fatalf("rejected redrive still ran records: %v", runs)
			}
			return
		}
		if err != nil || report.Requeued != 2 || report.Failed != 0 {
			t.Fatalf("redrive: err = %v, report = %+v, want requeued 2", err, report)
		}
		deadline := time.Now().Add(h.ReceiveWithin)
		for {
			mu.Lock()
			done := runs["perm-1"] == 2 && runs["perm-2"] == 2
			mu.Unlock()
			if done {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("redriven records did not run again")
			}
			time.Sleep(5 * time.Millisecond)
		}
		mu.Lock()
		if runs["fail-1"] != 1 || runs["fail-2"] != 1 {
			t.Fatalf("redrive touched records outside the filter: %v", runs)
		}
		mu.Unlock()
		if n, _ := bus.CountDeadLetters(ctx, ref); n != 2 {
			t.Fatalf("DLQ count = %d, want the 2 older records that stayed", n)
		}
		drain(t, bus, h.ReceiveWithin)
	})

	// With DLQErrorDetail on, a dead letter carries the Redactor's text
	// and never the raw error. With it off (the default) there is no detail.
	t.Run("dlq_error_detail_redacted_and_off_by_default", func(t *testing.T) {
		const secret = "hunter2-do-not-store"
		run := func(t *testing.T, cfg eventbus.Config) transport.DeadLetter {
			t.Helper()
			_, bus, topo := newTaskBus(t, h, cfg, eventbus.WithMaxAttempts(1), func(context.Context, eventbus.Job) error {
				return errors.New("db password is " + secret)
			})
			start(t, bus)
			mustEnqueue(t, bus, topo.JobType)
			record := waitDLQ(t, bus, topo, h.ReceiveWithin)
			drain(t, bus, h.ReceiveWithin)
			return record
		}
		check := func(t *testing.T, record transport.DeadLetter) {
			t.Helper()
			for name, field := range map[string]string{"reason": record.Reason, "error": record.LastError, "detail": record.Detail, "source": record.Source} {
				if strings.Contains(field, secret) {
					t.Fatalf("raw error text reached the %s field: %+v", name, record)
				}
			}
		}

		// Each run is its own subtest: the topology is named after t.Name(), and
		// a broker shared between runs would otherwise hand the second run the
		// first run's dead letter.
		var off, on transport.DeadLetter
		t.Run("off", func(t *testing.T) {
			off = run(t, eventbus.DefaultConfig())
			check(t, off)
			if off.Detail != "" {
				t.Fatalf("detail = %q with DLQErrorDetail off", off.Detail)
			}
		})
		t.Run("redacted", func(t *testing.T) {
			cfg := eventbus.DefaultConfig()
			cfg.DLQErrorDetail = eventbus.DLQErrorDetailRedacted
			cfg.Redactor = func(error) string { return "database credentials rejected" }
			on = run(t, cfg)
			check(t, on)
			if on.Detail != "database credentials rejected" {
				t.Fatalf("detail = %q, want the Redactor text", on.Detail)
			}
		})
		if on.LastError != off.LastError || on.Reason != off.Reason {
			t.Fatalf("detail changed the fixed fields: off %+v, on %+v", off, on)
		}
	})

	// A retry republishes the envelope behind later messages, so order
	// is kept only while nothing is retried. Documented in reference/README.md
	// ("Ordering And Concurrency Keys"); a change here is a contract change.
	t.Run("retry_lets_later_same_key_message_overtake", func(t *testing.T) {
		calls := make(chan string, 4)
		tr, bus, topo := newTaskBus(t, h, eventbus.DefaultConfig(), serialKeyTopology(2), orderedHandler(calls))
		start(t, bus)
		enqueueSameKey(t, bus, tr, topo, "m1", "m2")
		// One worker plus a key limit of 1: the strictest local serialization.
		for _, want := range []string{"m1:1", "m2:1"} {
			if got := receive(t, calls, h.ReceiveWithin); got != want {
				t.Fatalf("delivery = %q, want %q", got, want)
			}
		}
		waitStats(t, bus, topo, h.ReceiveWithin, func(stats transport.TopologyStats) bool { return stats.Delayed == 1 })
		dispatch(t, h, tr, topo, time.Now().Add(24*time.Hour), 1)
		if got := receive(t, calls, h.ReceiveWithin); got != "m1:2" {
			t.Fatalf("retry delivery = %q, want m1:2 after m2:1", got)
		}
		waitStats(t, bus, topo, h.ReceiveWithin, settled)
		drain(t, bus, h.ReceiveWithin)
	})

	t.Run("max_attempts_one_keeps_same_key_order", func(t *testing.T) {
		calls := make(chan string, 4)
		tr, bus, topo := newTaskBus(t, h, eventbus.DefaultConfig(), serialKeyTopology(1), orderedHandler(calls))
		start(t, bus)
		enqueueSameKey(t, bus, tr, topo, "m1", "m2")
		for _, want := range []string{"m1:1", "m2:1"} {
			if got := receive(t, calls, h.ReceiveWithin); got != want {
				t.Fatalf("delivery = %q, want %q", got, want)
			}
		}
		record := waitDLQ(t, bus, topo, h.ReceiveWithin)
		if record.Reason != "max_attempts_exceeded" || record.Attempts != 1 {
			t.Fatalf("dead letter = %+v", record)
		}
		expectNoString(t, calls)
		drain(t, bus, h.ReceiveWithin)
	})
}

// serialKeyTopology runs one worker with a process-local key limit of 1.
func serialKeyTopology(maxAttempts int) eventbus.TopologyOption {
	return func(topo *eventbus.Topology) {
		eventbus.WithConcurrency(1)(topo)
		eventbus.WithMaxAttempts(maxAttempts)(topo)
		eventbus.WithConcurrencyKeyLimit(1)(topo)
	}
}

// orderedHandler reports "<payload>:<attempt>" and fails m1's first attempt.
func orderedHandler(calls chan<- string) eventbus.Handler {
	return func(_ context.Context, job eventbus.Job) error {
		var payload string
		if err := job.Decode(&payload); err != nil {
			return err
		}
		calls <- fmt.Sprintf("%s:%d", payload, job.Attempt())
		if payload == "m1" && job.Attempt() == 1 {
			return errors.New("synthetic retry")
		}
		return nil
	}
}

// enqueueSameKey publishes payloads in order under one key, adding the broker
// ordering key only where the transport advertises it (Kafka).
func enqueueSameKey(t *testing.T, bus eventbus.Bus, tr transport.Transport, topo transport.Topology, payloads ...string) {
	t.Helper()
	opts := []eventbus.JobOption{eventbus.WithConcurrencyKey("account-7")}
	if tr.Capabilities().SupportsBrokerOrdering() {
		opts = append(opts, eventbus.WithBrokerOrderingKey("account-7"))
	}
	for _, payload := range payloads {
		if err := bus.Enqueue(context.Background(), topo.JobType, payload, opts...); err != nil {
			t.Fatal(err)
		}
	}
}

func expectNoString(t *testing.T, calls <-chan string) {
	t.Helper()
	select {
	case got := <-calls:
		t.Fatalf("unexpected handler call %q", got)
	case <-time.After(500 * time.Millisecond):
	}
}

type reconnectTransport struct {
	transport.Transport
	forced   int32
	lifetime time.Duration

	calls     atomic.Int32
	active    atomic.Int32
	maxActive atomic.Int32
	completed chan int

	label string
}

const sessionGoroutineLabel = "eventbus.contract.session"

func (t *reconnectTransport) Consume(ctx context.Context, sub transport.Subscription, deliver func(transport.Delivery)) error {
	// Labels are inherited by driver goroutines created in this Consume scope.
	// They identify owned session work independently of unrelated SDK goroutines.
	sessionCtx := pprof.WithLabels(ctx, pprof.Labels(sessionGoroutineLabel, t.label))
	pprof.SetGoroutineLabels(sessionCtx)
	defer pprof.SetGoroutineLabels(ctx)
	active := t.active.Add(1)
	defer t.active.Add(-1)
	for current := t.maxActive.Load(); active > current && !t.maxActive.CompareAndSwap(current, active); current = t.maxActive.Load() {
	}
	call := t.calls.Add(1)
	if call > t.forced {
		return t.Transport.Consume(sessionCtx, sub, deliver)
	}
	sessionCtx, cancel := context.WithCancel(sessionCtx)
	timer := time.AfterFunc(t.lifetime, cancel)
	err := t.Transport.Consume(sessionCtx, sub, deliver)
	timer.Stop()
	cancel()
	t.completed <- int(call)
	if err == nil || errors.Is(err, context.Canceled) {
		return fmt.Errorf("contract reconnect session %d ended", call)
	}
	return err
}

// Native clients may cancel broker loops during Close without waiting for every
// goroutine's final return. Wait on the actual invariant: after Drain, no worker
// inherited from any owned Consume scope may remain. Never sample global count
// during live reconnects; lazy SDK startup and asynchronous exits make it noisy.
func waitSessionGoroutines(ctx context.Context, label string) error {
	marker := fmt.Sprintf("%q:%q", sessionGoroutineLabel, label)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		var profile bytes.Buffer
		if err := pprof.Lookup("goroutine").WriteTo(&profile, 1); err != nil {
			return err
		}
		if !strings.Contains(profile.String(), marker) {
			return nil
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("session goroutines remain after drain: %w\n%s", ctx.Err(), profile.String())
		case <-ticker.C:
		}
	}
}

func newTaskBus(t *testing.T, h Harness, cfg eventbus.Config, option eventbus.TopologyOption, handler eventbus.Handler) (transport.Transport, eventbus.Bus, transport.Topology) {
	t.Helper()
	tr := h.New(t)
	topo := h.Topology(t.Name(), transport.TaskTopology)
	bus, err := openTaskBus(tr, topo, cfg, option, handler)
	if err != nil {
		t.Fatal(err)
	}
	registerCleanup(t, bus, h.ReceiveWithin)
	return tr, bus, topo
}

func registerCleanup(t *testing.T, bus eventbus.Bus, within time.Duration) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), within)
		defer cancel()
		err := bus.Close(ctx)
		if err != nil && !errors.Is(err, eventbus.ErrBusClosed) && !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("contract Bus cleanup: %v", err)
		}
	})
}

func openTaskBus(tr transport.Transport, topo transport.Topology, cfg eventbus.Config, option eventbus.TopologyOption, handler eventbus.Handler) (eventbus.Bus, error) {
	cfg.Namespace = topo.Namespace
	bus, err := eventbus.Open(cfg, eventbus.WithTransport(tr))
	if err != nil {
		return nil, err
	}
	options := make([]eventbus.TopologyOption, 0, len(topo.Options)+1)
	for key, value := range topo.Options {
		options = append(options, eventbus.WithOption(key, value))
	}
	if option != nil {
		options = append(options, option)
	}
	if err := bus.DeclareTask(topo.JobType, options...); err != nil {
		return nil, err
	}
	if err := bus.HandleTask(topo.JobType, handler); err != nil {
		return nil, err
	}
	return bus, nil
}

func start(t *testing.T, bus eventbus.Bus) {
	t.Helper()
	if err := bus.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func mustEnqueue(t *testing.T, bus eventbus.Bus, name string) {
	t.Helper()
	if err := bus.Enqueue(context.Background(), name, "payload"); err != nil {
		t.Fatal(err)
	}
}

func dispatch(t *testing.T, h Harness, tr transport.Transport, topo transport.Topology, now time.Time, want int64) {
	t.Helper()
	got, err := h.DispatchDue(context.Background(), tr, topo, now)
	if err != nil || (want == 0 && got != 0) || (want > 0 && got < want) {
		t.Fatalf("dispatch due = %d, %v; want %s%d", got, err, map[bool]string{true: "at least ", false: ""}[want > 0], want)
	}
}

func waitDLQ(t *testing.T, bus eventbus.Bus, topo transport.Topology, within time.Duration) transport.DeadLetter {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		count, err := bus.CountDeadLetters(context.Background(), eventbus.TaskRef(topo.JobType))
		if err != nil {
			t.Fatal(err)
		}
		if count == 0 {
			if time.Now().After(deadline) {
				t.Fatal("timed out waiting for dead letter")
			}
			time.Sleep(5 * time.Millisecond)
			continue
		}
		page, err := bus.ListDeadLetters(context.Background(), eventbus.TaskRef(topo.JobType), "", 10)
		if err != nil {
			if time.Now().After(deadline) {
				t.Fatal(err)
			}
			time.Sleep(5 * time.Millisecond)
			continue
		}
		if len(page.Records) > 0 {
			return page.Records[0]
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func waitStats(t *testing.T, bus eventbus.Bus, topo transport.Topology, within time.Duration, ready func(transport.TopologyStats) bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		stats, err := bus.TopologyStats(context.Background(), eventbus.TaskRef(topo.JobType))
		if err != nil {
			t.Fatal(err)
		}
		if ready(stats) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for stats, last = %+v", stats)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func timeoutConfig() eventbus.Config {
	cfg := eventbus.DefaultConfig()
	cfg.ProcessTimeout = 25 * time.Millisecond
	return cfg
}

func expectNoCall(t *testing.T, calls <-chan int) {
	t.Helper()
	select {
	case got := <-calls:
		t.Fatalf("unexpected handler call, attempt = %d", got)
	case <-time.After(500 * time.Millisecond):
	}
}

func settled(stats transport.TopologyStats) bool {
	return stats.Pending == 0 && stats.Delayed == 0 && stats.InFlight == 0 && stats.DLQ == 0
}

func drain(t *testing.T, bus eventbus.Bus, within time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), within)
	defer cancel()
	if err := bus.Drain(ctx); err != nil {
		t.Fatal(err)
	}
}

func wrongRouteEnvelope(topo transport.Topology) []byte {
	payload, _, err := eventbus.NewCodec(nil).EncodeTopology(eventbus.TaskTopology, topo.JobType+"_other", "payload", 1)
	if err != nil {
		panic(err)
	}
	return payload
}

func receive[T any](t *testing.T, ch <-chan T, within time.Duration) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(within):
		var zero T
		t.Fatalf("timed out waiting for %s", strings.TrimPrefix(t.Name(), "Test"))
		return zero
	}
}
