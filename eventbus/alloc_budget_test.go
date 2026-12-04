package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"runtime"
	"testing"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// Allocation budgets.
//
// Wall-clock benchmarks are too noisy to gate on, but allocation
// counts are exact and machine independent: two runs of the same code gave
// identical allocs/op. Each budget is the measured count for that Go minor
// version, with no slack, so ANY extra allocation on these hot paths fails.
//
// The counts depend on the Go version (encoding/json allocates far less from
// Go 1.27) and on the race detector, so budgets are keyed by minor version.
// A version without an entry, or a -race build, skips the test instead of
// guessing. To accept an intended change, update the number and say why in the
// commit message. Covers the synchronous hot paths only; EngineDispatch and
// MemoryTransportRoundTrip cross goroutines, so AllocsPerRun is not exact there.

type allocBudget struct {
	name string
	run  func() func()
	// max allocations per call, by Go minor version ("go1.26").
	max map[string]float64
}

func TestAllocBudgets(t *testing.T) {
	if raceEnabled {
		t.Skip("the race detector changes allocation counts")
	}
	minor := regexp.MustCompile(`^go\d+\.\d+`).FindString(runtime.Version())
	codec := NewCodec(nil)
	payload := benchmarkPayload{ID: 9_007_199_254_740_993, Name: "benchmark", Enabled: true}
	encoded, _, err := codec.EncodeTopology(TaskTopology, "benchmark.codec", payload, 5)
	if err != nil {
		t.Fatal(err)
	}

	budgets := []allocBudget{
		{name: "guardCall without panic", max: map[string]float64{"go1.26": 0, "go1.27": 0},
			run: func() func() {
				return func() { guardCall(panicScopeMetrics, "budget", nil, func() {}) }
			}},
		{name: "Codec.EncodeTopology", max: map[string]float64{"go1.26": 7, "go1.27": 8},
			run: func() func() {
				return func() { _, _, _ = codec.EncodeTopology(TaskTopology, "benchmark.codec", payload, 5) }
			}},
		// A valid v3 envelope is decoded in one pass instead of two (15 -> 9, 3 -> 2).
		{name: "Codec.Decode", max: map[string]float64{"go1.26": 9, "go1.27": 2},
			run: func() func() {
				return func() { _, _ = codec.Decode(encoded) }
			}},
		{name: "Bus.Enqueue", max: map[string]float64{"go1.26": 9, "go1.27": 10},
			run: func() func() {
				bus, err := Open(DefaultConfig(), WithTransport(&benchmarkTransport{}))
				if err != nil {
					t.Fatal(err)
				}
				if err := bus.DeclareTask("budget.enqueue"); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = bus.Close(context.Background()) })
				return func() { _ = bus.Enqueue(context.Background(), "budget.enqueue", payload) }
			}},
		// Watchdog: the handler runs in its own goroutine so a hung handler cannot
		// hold the worker slot. That costs a goroutine, a result channel and a grace
		// timer per delivery (+7 allocations).
		{name: "processDelivery ack", max: map[string]float64{"go1.26": 30, "go1.27": 23},
			run: func() func() {
				return processDeliveryAllocCase(t, func(context.Context, Job) error { return nil })
			}},
		{name: "processDelivery retry", max: map[string]float64{"go1.26": 40, "go1.27": 33},
			run: func() func() {
				return processDeliveryAllocCase(t, func(context.Context, Job) error { return errors.New("budget") })
			}},
	}

	for _, b := range budgets {
		t.Run(b.name, func(t *testing.T) {
			limit, known := b.max[minor]
			if !known {
				t.Skipf("no allocation budget recorded for %s", minor)
			}
			run := b.run()
			// AllocsPerRun already averages and discards the first call; take the
			// lowest of several measurements so a stray GC-time allocation from
			// another goroutine cannot fail the test.
			got := testing.AllocsPerRun(200, run)
			for range 4 {
				got = min(got, testing.AllocsPerRun(200, run))
			}
			if got > limit {
				t.Fatalf("%s allocates %.0f per call on %s, budget is %.0f. If the increase is intended, update the budget in alloc_budget_test.go and explain it in the commit message",
					b.name, got, minor, limit)
			}
			if got < limit {
				t.Logf("%s allocates %.0f per call, below budget %.0f; consider tightening the budget", b.name, got, limit)
			}
		})
	}
}

// processDeliveryAllocCase drives the consume path with an in-memory delivery.
func processDeliveryAllocCase(t *testing.T, handler Handler) func() {
	t.Helper()
	cfg := DefaultConfig()
	cfg.RetryPolicy = ConstantBackoff{}
	eng := newEngine(cfg, nil, NewCodec(nil))
	t.Cleanup(eng.cancel)
	t.Cleanup(eng.workerCancel)
	_, env, err := NewCodec(nil).EncodeTopology(TaskTopology, "task", map[string]int{"n": 1}, 3)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	return func() {
		d := &metadataDelivery{message: transport.Message{ID: "m", Type: "task", Payload: payload}}
		eng.processDelivery(TaskTopology, "task", "", handler, d, 0)
	}
}
