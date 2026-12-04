//go:build integration

package chaos

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
)

// Soak and SLO measurement.
//
//	EVENTBUS_SOAK_DURATION=60m EVENTBUS_SOAK_DRIVER=redis go test -tags=integration \
//	    -run TestSoak -timeout 100m ./examples/eventbus/chaos
//
// One run is divided into equal phases; the first and last are quiet:
//
//	warmup    steady load, resource baseline taken at its end
//	hang      a fraction of handlers ignore cancellation (must be abandoned, not leak workers)
//	dlq       a fraction of handlers fail permanently (DLQ fills, queue keeps moving)
//	slow      the broker is paused for a few seconds, repeatedly
//	recovery  the faults stop; the backlog drains
//	quiet     steady load again: the numbers that count for the SLO and for leak checks
//
// It then compares the quiet end with the warmup baseline for goroutines, heap
// and RSS, and checks that nothing was lost and that abandoned handlers return to
// zero once the hung ones are released.

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func soakDuration(t *testing.T) time.Duration {
	t.Helper()
	raw := os.Getenv("EVENTBUS_SOAK_DURATION")
	if raw == "" {
		t.Skip("set EVENTBUS_SOAK_DURATION (for example 10m or 60m) to run the soak")
	}
	d, err := time.ParseDuration(raw)
	if err != nil || d < 2*time.Minute {
		t.Fatalf("EVENTBUS_SOAK_DURATION %q must be a duration of at least 2m", raw)
	}
	return d
}

type phaseStat struct {
	Name         string  `json:"name"`
	Seconds      float64 `json:"seconds"`
	AckedDelta   uint64  `json:"acked_in_phase"`
	DLQAtEnd     int64   `json:"dlq_at_end"`
	LagAtEnd     int64   `json:"lag_at_end"`
	AbandonedMax int     `json:"abandoned_max"`
}

type soakResult struct {
	Driver                 string      `json:"driver"`
	Duration               string      `json:"duration"`
	Phases                 []phaseStat `json:"phases"`
	Summary                Summary     `json:"summary"`
	Drifts                 []Drift     `json:"drifts"`
	BrokerDrift            Drift       `json:"broker_drift_informational"`
	HungReleased           uint64      `json:"hung_handlers_released"`
	GoroutinesAfterRelease int         `json:"goroutines_after_release"`
	AbandonedEnd           int         `json:"abandoned_at_end"`
	PublishErrors          uint64      `json:"publish_errors"`
	Quiet                  sloNumbers  `json:"quiet"`
	Samples                []Sample    `json:"samples"`
}

// sloNumbers are measured only while no fault is active.
type sloNumbers struct {
	RatePerSecond      float64 `json:"publish_rate_per_second"`
	PublishP50Ms       float64 `json:"publish_p50_ms"`
	PublishP95Ms       float64 `json:"publish_p95_ms"`
	PublishP99Ms       float64 `json:"publish_p99_ms"`
	EndToEndP50Ms      float64 `json:"end_to_end_p50_ms"`
	EndToEndP95Ms      float64 `json:"end_to_end_p95_ms"`
	EndToEndP99Ms      float64 `json:"end_to_end_p99_ms"`
	MaxLag             int64   `json:"max_lag"`
	MaxOldestAgeSecond float64 `json:"max_oldest_age_seconds"`
}

// TestSoak is the standard soak: DLQ fill and a slow broker, no hung handlers.
// It is the run behind the published SLO numbers.
func TestSoak(t *testing.T) { runSoak(t, false) }

// TestSoakHungHandlers adds the hang phase: 0.5% of messages run a handler that
// ignores its context until the end of the run. The engine abandons each after
// ProcessTimeout + HandlerAbandonGrace and settles it as a timeout (a retry, then
// the DLQ), so Redis and Kafka keep consuming (before that fix they stopped for
// good). It is opt-in because it holds a goroutine per hung message for the
// whole run and, on Kafka, serialises behind them.
func TestSoakHungHandlers(t *testing.T) {
	if os.Getenv("EVENTBUS_SOAK_HANG") != "1" {
		t.Skip("set EVENTBUS_SOAK_HANG=1 to add the hung-handler phase to the soak")
	}
	runSoak(t, true)
}

func runSoak(t *testing.T, withHang bool) {
	t.Helper()
	total := soakDuration(t)
	driver := os.Getenv("EVENTBUS_SOAK_DRIVER")
	if driver == "" {
		driver = "redis"
	}
	if driver != "redis" && driver != "nats" && driver != "kafka" {
		t.Fatalf("EVENTBUS_SOAK_DRIVER %q: want redis, nats or kafka", driver)
	}
	d := newDocker(t)
	variant := ""
	if driver == "redis" {
		variant = "aof-everysec"
	}
	fx := d.start(driver, variant)

	const rate = 150.0 // per producer; 2 producers
	capacity := int(2*rate*total.Seconds()*1.2) + 10_000
	r := newRig(t, fx, rigOptions{
		rate: rate, producers: 2, payloadSize: 512, concurrency: 8, capacity: capacity,
		process: 3 * time.Second, grace: time.Second, maxAband: 0, maxAttempts: 2,
		redisMaxDLQ: 5_000_000,
	})
	if _, ok := r.waitConsumersRunning(60 * time.Second); !ok {
		t.Fatal("consumers never became running")
	}

	// Scenario switches. hung handlers block until released at the very end, so
	// the engine has to abandon them (they ignore ctx) and the abandoned gauge
	// must come back to zero once they return.
	var hungNow, hungReleased atomic.Uint64
	release := make(chan struct{})
	var hang, failPermanent atomic.Bool
	r.setHook(func(ctx context.Context, seq uint64, repeat bool) error {
		switch {
		case hang.Load() && seq%200 == 0 && !repeat: // 0.5% of messages
			hungNow.Add(1)
			<-release // ignores ctx on purpose
			hungReleased.Add(1)
			return nil
		case failPermanent.Load() && seq%10 == 0: // 10% of messages
			return eventbus.MarkPermanent(fmt.Errorf("soak: injected permanent failure"))
		}
		return nil
	})

	r.startProducers()
	begin := time.Now()
	phaseLen := total / time.Duration(5+boolInt(withHang))
	type phase struct {
		name  string
		enter func()
		leave func()
	}
	pauseStop := make(chan struct{})
	pauseDone := make(chan struct{})
	phases := []phase{{name: "warmup"}}
	if withHang {
		phases = append(phases, phase{name: "hang", enter: func() { hang.Store(true) }, leave: func() { hang.Store(false) }})
	}
	phases = append(phases, []phase{
		{name: "dlq", enter: func() { failPermanent.Store(true) }, leave: func() { failPermanent.Store(false) }},
		{name: "slow", enter: func() {
			go func() {
				defer close(pauseDone)
				for {
					select {
					case <-pauseStop:
						return
					case <-time.After(20 * time.Second):
					}
					fx.pause()
					select {
					case <-pauseStop:
						fx.unpause()
						return
					case <-time.After(3 * time.Second):
					}
					fx.unpause()
				}
			}()
		}, leave: func() { close(pauseStop); <-pauseDone }},
		{name: "recovery"},
		{name: "quiet", enter: func() { r.quiet.Store(true) }},
	}...)

	var (
		samples []Sample
		stats   []phaseStat
		maxLag  int64
		maxAge  float64
	)
	interval := total / 120
	if interval < 5*time.Second {
		interval = 5 * time.Second
	}
	if interval > 30*time.Second {
		interval = 30 * time.Second
	}
	for i, p := range phases {
		if p.enter != nil {
			p.enter()
		}
		start := time.Now()
		ackedAtStart := r.ledger.Summary().Acked
		phaseEnd := begin.Add(time.Duration(i+1) * phaseLen)
		ps := phaseStat{Name: p.name}
		for time.Now().Before(phaseEnd) {
			time.Sleep(interval)
			s := r.sample(time.Since(begin))
			samples = append(samples, s)
			if s.Abandoned > ps.AbandonedMax {
				ps.AbandonedMax = s.Abandoned
			}
			if p.name == "quiet" {
				maxLag, maxAge = max(maxLag, s.Lag), max(maxAge, s.OldestSec)
			}
			t.Logf("[%s] t=%s goroutines=%d heap=%.0fMiB rss=%.0fMiB broker=%.0fMiB lag=%d dlq=%d abandoned=%d acked=%d delivered=%d",
				p.name, s.At.Round(time.Second), s.Goroutines, s.HeapMiB, s.RSSMiB, s.BrokerMiB, s.Lag, s.DLQ, s.Abandoned, s.Acked, s.Delivered)
		}
		ps.Seconds = time.Since(start).Seconds()
		ps.AckedDelta = r.ledger.Summary().Acked - ackedAtStart
		if last := len(samples) - 1; last >= 0 {
			ps.DLQAtEnd, ps.LagAtEnd = samples[last].DLQ, samples[last].Lag
		}
		stats = append(stats, ps)
		if p.leave != nil {
			p.leave()
		}
	}
	quietEnd := time.Since(begin)
	r.stopProducers()

	// Let the hung handlers go, then wait for the abandoned gauge to reach zero.
	close(release)
	deadline := time.Now().Add(60 * time.Second)
	for r.abandoned() != 0 && time.Now().Before(deadline) {
		time.Sleep(500 * time.Millisecond)
	}
	abandonedEnd := r.abandoned()
	_, drained := r.waitDrained(180 * time.Second)
	// Hung handlers hold goroutines until they return, so the goroutine count
	// during the run is expected to be baseline + 2 per abandoned handler. The
	// real leak check is that it returns to the baseline once they are released.
	time.Sleep(3 * time.Second)
	afterRelease := r.sample(time.Since(begin))

	sum := r.ledger.Summary()
	early := Window(samples, phaseLen/2, phaseLen+interval)          // end of warmup
	late := Window(samples, quietEnd-phaseLen/2, quietEnd+time.Hour) // second half of the quiet phase
	drifts := []Drift{
		// Goroutines minus 2 per abandoned handler (the handler and its watcher).
		CheckDrift("goroutines_minus_abandoned", early, late, func(s Sample) float64 { return float64(s.Goroutines - 2*s.Abandoned) }, 0.25, 30),
		CheckDrift("heap_inuse_mib", early, late, func(s Sample) float64 { return s.HeapMiB }, 0.25, 20),
		// RSS minus the harness's own ledger, which grows 8 B per message.
		CheckDrift("rss_minus_ledger_mib", early, late, func(s Sample) float64 { return s.RSSMiB - s.LedgerMiB }, 0.30, 40),
	}
	// The broker's own memory is not the engine's, so it is reported but does not
	// fail the run: a broker legitimately grows with its retention.
	brokerDrift := CheckDrift("broker_mem_mib", early, late, func(s Sample) float64 { return s.BrokerMiB }, 0.50, 100)
	quietSecs := phaseLen.Seconds()
	res := soakResult{
		Driver: driver, Duration: total.String(), Phases: stats, Summary: sum, Drifts: drifts,
		HungReleased: hungReleased.Load(), AbandonedEnd: abandonedEnd, PublishErrors: r.publishErrs.Load(),
		Quiet: sloNumbers{
			RatePerSecond: float64(r.publishQuietN.Load()) / quietSecs,
			PublishP50Ms:  r.publishQuiet.Percentile(0.50), PublishP95Ms: r.publishQuiet.Percentile(0.95), PublishP99Ms: r.publishQuiet.Percentile(0.99),
			EndToEndP50Ms: r.latencyQuiet.Percentile(0.50), EndToEndP95Ms: r.latencyQuiet.Percentile(0.95), EndToEndP99Ms: r.latencyQuiet.Percentile(0.99),
			MaxLag: maxLag, MaxOldestAgeSecond: maxAge,
		},
		BrokerDrift: brokerDrift, Samples: samples,
	}
	res.GoroutinesAfterRelease = afterRelease.Goroutines
	t.Logf("RESULT %s", mustJSON(struct {
		soakResult
		Samples int `json:"samples"`
	}{res, len(samples)}))
	writeResult(t, "soak-"+driver, res)

	// Verdicts.
	if !drained {
		t.Errorf("not drained after the faults stopped: %+v", sum)
	}
	if sum.Lost != 0 {
		t.Errorf("LOST %d acked messages (sample %v)", sum.Lost, sum.LostSample)
	}
	if withHang {
		if hungNow.Load() == 0 {
			t.Error("the hang phase hung no handler: the scenario proved nothing")
		}
		if hungReleased.Load() != hungNow.Load() {
			t.Errorf("%d handlers hung but only %d returned after release", hungNow.Load(), hungReleased.Load())
		}
		if abandonedEnd != 0 {
			t.Errorf("abandoned handlers = %d after every hung handler returned, want 0", abandonedEnd)
		}
	} else if hungNow.Load() != 0 || abandonedEnd != 0 {
		t.Errorf("no handler was meant to hang, yet %d hung and %d are abandoned", hungNow.Load(), abandonedEnd)
	}
	if baseline := samples[0].Goroutines; afterRelease.Goroutines > baseline+30 {
		t.Errorf("goroutines = %d after every hung handler returned, baseline %d (allowed +30): the abandoned handlers' goroutines leaked", afterRelease.Goroutines, baseline)
	}
	for _, ph := range res.Phases {
		if ph.Name == "dlq" && ph.DLQAtEnd == 0 {
			t.Error("the dlq phase dead-lettered nothing: the scenario proved nothing")
		}
	}
	for _, dr := range drifts {
		if dr.EarlyN < 3 || dr.LateN < 3 {
			t.Errorf("%s: too few samples to judge (early %d, late %d); run longer", dr.Name, dr.EarlyN, dr.LateN)
			continue
		}
		if dr.Exceeded {
			t.Errorf("%s grew: early median %.1f, late median %.1f, allowed %.1f (slope %.1f/hour)", dr.Name, dr.Early, dr.Late, dr.Allowed, dr.SlopePerHour)
		}
	}
}
