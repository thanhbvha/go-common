//go:build integration

package chaos

import (
	"context"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
)

// Hung-handler scenarios. A handler that ignores its context
// is abandoned by the engine after ProcessTimeout + HandlerAbandonGrace. Before
// the fix the delivery was left unsettled and Redis (a permit per delivery) and
// Kafka (a partition per batch) stopped consuming; NATS recovered. These tests
// pin the fixed behavior on every driver.

func requireHang(t *testing.T) {
	t.Helper()
	if os.Getenv("EVENTBUS_CHAOS") != "1" {
		t.Skip("set EVENTBUS_CHAOS=1 to run the hung-handler drills (they start Docker containers)")
	}
	if testing.Short() {
		t.Skip("slow")
	}
}

// TestHungHandlersDoNotStopConsumption hangs more handlers than the driver's
// delivery capacity (Redis: Concurrency + Prefetch = 12) and checks that every
// acked message is still delivered once they return.
func TestHungHandlersDoNotStopConsumption(t *testing.T) {
	requireHang(t)
	for _, driver := range []string{"redis", "nats", "kafka"} {
		t.Run(driver, func(t *testing.T) {
			d := newDocker(t)
			fx := d.start(driver, "aof-everysec")
			// MaxAbandonedHandlers is high so the degraded flag is not what is tested.
			r := newRig(t, fx, rigOptions{rate: 100, producers: 1, payloadSize: 64, concurrency: 4,
				process: 2 * time.Second, grace: time.Second, maxAttempts: 4, maxAband: 1000})
			if _, ok := r.waitConsumersRunning(30 * time.Second); !ok {
				t.Fatal("consumers never became running")
			}
			const hangCount = 16 // more than concurrency 4 + prefetch 8 = 12
			var budget, hung atomic.Int64
			budget.Store(hangCount)
			release := make(chan struct{})
			r.setHook(func(ctx context.Context, seq uint64, repeat bool) error {
				if !repeat && budget.Add(-1) >= 0 {
					hung.Add(1)
					<-release // ignores ctx on purpose
				}
				return nil
			})
			r.startProducers()
			// Wait until every hung handler has been abandoned and is STILL hung. On
			// Kafka this takes about hangCount x (ProcessTimeout + grace) = 48 s,
			// because one delivery per partition is in flight at a time and the
			// unkeyed messages share a partition, so the hung ones go one after the
			// other. That is the design, not a stall.
			deadline := time.Now().Add(3 * time.Minute)
			for (hung.Load() < hangCount || r.abandoned() < hangCount) && time.Now().Before(deadline) {
				time.Sleep(500 * time.Millisecond)
			}
			peak := r.abandoned()
			if hung.Load() != hangCount || peak != hangCount {
				t.Fatalf("hung %d, abandoned %d after the wait, want %d each: the scenario proved nothing", hung.Load(), peak, hangCount)
			}
			// With hangCount handlers abandoned and still running, consumption must go on.
			before := r.ledger.Summary().Delivered
			time.Sleep(10 * time.Second)
			during := r.ledger.Summary().Delivered - before
			close(release)
			time.Sleep(10 * time.Second)
			r.stopProducers()
			_, drained := r.waitDrained(60 * time.Second)
			s := r.ledger.Summary()
			t.Logf("RESULT %s", mustJSON(map[string]any{"driver": driver, "hung": hung.Load(), "abandoned_peak": peak,
				"delivered_in_10s_while_all_hung": during, "summary": s, "drained": drained}))
			writeResult(t, "hung-"+driver, map[string]any{"hung": hung.Load(), "abandoned_peak": peak, "delivered_in_10s_while_all_hung": during, "summary": s, "drained": drained})
			if !drained || s.Lost != 0 {
				t.Errorf("consumption did not recover: drained=%v lost=%d (sample %v)", drained, s.Lost, s.LostSample)
			}
			// Consumption must continue WHILE the handlers are still hung, not only
			// after they return: with the old behavior it stopped at the hang count.
			if during < 100 {
				t.Errorf("only %d messages were delivered in 10 s with %d handlers abandoned and still hung: consumption stalled", during, hangCount)
			}
		})
	}
}

// TestAbandonedHandlerKeyIsHeldAndOtherKeysKeepFlowing: with a concurrency key
// limit of 1, a hung handler holds its key until it returns, so a retry of the
// same message does not run beside it (no overlap), while messages with other
// keys keep flowing.
func TestAbandonedHandlerKeyIsHeldAndOtherKeysKeepFlowing(t *testing.T) {
	requireHang(t)
	for _, driver := range []string{"redis", "nats", "kafka"} {
		t.Run(driver, func(t *testing.T) {
			d := newDocker(t)
			fx := d.start(driver, "aof-everysec")
			r := newRig(t, fx, rigOptions{rate: 100, producers: 1, payloadSize: 64, concurrency: 4,
				process: 2 * time.Second, grace: time.Second, maxAttempts: 6, maxAband: 1000,
				topoOptions: []eventbus.TopologyOption{eventbus.WithConcurrencyKeyLimit(1)},
				// message 5 carries the key "hot"; every other message has its own key
				keyOf: func(seq uint64) string {
					if seq == 5 {
						return "hot"
					}
					return ""
				}})
			if _, ok := r.waitConsumersRunning(30 * time.Second); !ok {
				t.Fatal("consumers never became running")
			}
			var mu sync.Mutex
			running := 0    // handlers for seq 5 running right now
			maxOverlap := 0 // most concurrent executions of the hot message
			executions := 0 // times the hot message's handler was entered
			release := make(chan struct{})
			r.setHook(func(ctx context.Context, seq uint64, repeat bool) error {
				if seq != 5 {
					return nil
				}
				mu.Lock()
				running++
				executions++
				maxOverlap = max(maxOverlap, running)
				first := executions == 1
				mu.Unlock()
				defer func() { mu.Lock(); running--; mu.Unlock() }()
				if first {
					<-release // the first execution hangs, ignoring ctx
				}
				return nil
			})
			r.startProducers()
			time.Sleep(12 * time.Second)
			deliveredWhileHung := r.ledger.Summary().Delivered
			mu.Lock()
			execDuring, overlapDuring := executions, maxOverlap
			mu.Unlock()
			close(release)
			time.Sleep(8 * time.Second)
			r.stopProducers()
			_, drained := r.waitDrained(60 * time.Second)
			mu.Lock()
			execAfter, overlapAfter := executions, maxOverlap
			mu.Unlock()
			s := r.ledger.Summary()
			t.Logf("RESULT %s", mustJSON(map[string]any{"driver": driver, "hot_executions_while_hung": execDuring, "hot_max_overlap_while_hung": overlapDuring,
				"hot_executions_total": execAfter, "hot_max_overlap_total": overlapAfter, "delivered_while_hung": deliveredWhileHung, "summary": s, "drained": drained}))
			writeResult(t, "hung-key-"+driver, map[string]any{"hot_executions_while_hung": execDuring, "hot_max_overlap_total": overlapAfter, "delivered_while_hung": deliveredWhileHung, "summary": s, "drained": drained})
			if overlapAfter > 1 {
				t.Errorf("the hot message ran %d times at once: the abandoned handler's key was not held", overlapAfter)
			}
			if deliveredWhileHung < 100 {
				t.Errorf("only %d messages delivered while the hot handler hung: other keys were blocked", deliveredWhileHung)
			}
			if !drained || s.Lost != 0 {
				t.Errorf("not drained or lost messages: drained=%v lost=%d", drained, s.Lost)
			}
		})
	}
}
