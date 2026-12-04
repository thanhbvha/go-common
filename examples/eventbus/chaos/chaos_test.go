//go:build integration

package chaos

import (
	"fmt"
	"os"
	"testing"
	"time"
)

// Fault drills. Each drill runs a producer against a real broker in a
// disposable container, breaks the broker while load is running, restores it,
// waits for the bus to recover and checks the ledger:
//
//	lost        acked by Publish but never delivered   (must be 0)
//	duplicates  deliveries beyond the first            (allowed: at-least-once)
//	recovery    time from the broker coming back until every consumer is running
//	drain       time until every acked message was delivered
//
// Faults: restart (SIGTERM), kill (SIGKILL), pause (socket open, nothing
// answers), disconnect (network cut). None models host power loss, and the
// brokers are single-node, so no failover is exercised.

type fault struct {
	name   string
	inject func(*fixture)
	heal   func(*fixture)
	hold   time.Duration // how long the broker stays broken
}

var faults = []fault{
	{name: "restart", hold: 0, inject: func(f *fixture) { f.restart() }, heal: func(*fixture) {}},
	{name: "kill", hold: 3 * time.Second, inject: func(f *fixture) { f.kill() }, heal: func(f *fixture) { f.startAgain() }},
	{name: "outage", hold: 8 * time.Second, inject: func(f *fixture) { f.stop() }, heal: func(f *fixture) { f.startAgain() }},
	{name: "pause", hold: 8 * time.Second, inject: func(f *fixture) { f.pause() }, heal: func(f *fixture) { f.unpause() }},
	{name: "network", hold: 8 * time.Second, inject: func(f *fixture) { f.disconnect() }, heal: func(f *fixture) { f.connect() }},
}

type drillResult struct {
	Driver        string  `json:"driver"`
	Variant       string  `json:"variant,omitempty"`
	Fault         string  `json:"fault"`
	HoldSeconds   float64 `json:"fault_hold_seconds"`
	Summary       Summary `json:"summary"`
	PublishErrors uint64  `json:"publish_errors"`
	// RecoverySeconds is measured from the moment the broker is serving again (its
	// own readiness probe passed) to the start of the first 2 s window in which
	// every consumer was running and Ready was nil. Negative: never recovered.
	RecoverySeconds float64 `json:"recovery_seconds"`
	DrainSeconds    float64 `json:"drain_seconds"`
	Drained         bool    `json:"drained"`
	// PublishResumeSeconds is the time from the broker serving again to the first
	// successful Publish. Health* count samples taken from the start of the fault
	// to the recovery window: how many saw Ready or Ping fail or a consumer that
	// was not running.
	PublishResumeSeconds float64 `json:"publish_resume_seconds"`
	PublishResumed       bool    `json:"publish_resumed"`
	HealthSamples        int64   `json:"health_samples"`
	ReadyErrSamples      int64   `json:"ready_err_samples"`
	PingErrSamples       int64   `json:"ping_err_samples"`
	NotRunningSamples    int64   `json:"not_running_samples"`
	PublishP99Ms         float64 `json:"publish_p99_ms"`
	PublishMaxMs         float64 `json:"publish_max_ms"` // longest single call, failures included
	LatencyP99Ms         float64 `json:"end_to_end_p99_ms"`
}

func requireChaos(t *testing.T) {
	t.Helper()
	if os.Getenv("EVENTBUS_CHAOS") != "1" {
		t.Skip("set EVENTBUS_CHAOS=1 to run the broker fault drills (they start and break Docker containers)")
	}
	if testing.Short() {
		t.Skip("fault drills are slow")
	}
}

func runDrill(t *testing.T, driver, variant string, f fault, opts rigOptions) drillResult {
	t.Helper()
	d := newDocker(t)
	fx := d.start(driver, variant)
	r := newRig(t, fx, opts)
	if _, ok := r.waitConsumersRunning(60 * time.Second); !ok {
		t.Fatal("consumers never became running before the fault")
	}
	r.startProducers()
	time.Sleep(4 * time.Second) // steady state before the fault

	probe := r.startHealthProbe()
	f.inject(fx)
	if f.hold > 0 {
		time.Sleep(f.hold)
	}
	f.heal(fx)
	if err := fx.waitReady(120 * time.Second); err != nil {
		t.Fatalf("broker did not come back: %v", err)
	}
	healed := time.Now()
	resume, resumed := r.waitPublishResumes(healed, 120*time.Second)
	recovery, recovered := r.waitConsumersRunning(120 * time.Second)
	hn, hReadyErr, hPingErr, hNotRunning := probe.finish()
	recoverySeconds := recovery.Seconds()
	if !recovered {
		recoverySeconds = -1
	}
	time.Sleep(4 * time.Second) // load continues after recovery
	r.stopProducers()
	drain, drained := r.waitDrained(120 * time.Second)

	res := drillResult{
		Driver: driver, Variant: variant, Fault: f.name, HoldSeconds: f.hold.Seconds(),
		Summary: r.ledger.Summary(), PublishErrors: r.publishErrs.Load(),
		RecoverySeconds: recoverySeconds, DrainSeconds: drain.Seconds(), Drained: drained,
		PublishResumeSeconds: resume.Seconds(), PublishResumed: resumed,
		HealthSamples: hn, ReadyErrSamples: hReadyErr, PingErrSamples: hPingErr, NotRunningSamples: hNotRunning,
		PublishP99Ms: r.publishLat.Percentile(0.99), PublishMaxMs: float64(r.maxPublish.Load()) / 1e6, LatencyP99Ms: r.latency.Percentile(0.99),
	}
	t.Logf("RESULT %s", mustJSON(res))
	writeResult(t, fmt.Sprintf("chaos-%s-%s-%s", driver, variantOrDefault(variant), f.name), res)
	return res
}

func variantOrDefault(v string) string {
	if v == "" {
		return "default"
	}
	return v
}

// TestChaosNoLoss is the contract: whatever the fault, a message that Publish
// accepted is delivered, and the consumers come back by themselves.
func TestChaosNoLoss(t *testing.T) {
	requireChaos(t)
	for _, driver := range []string{"redis", "nats", "kafka"} {
		variant := ""
		if driver == "redis" {
			variant = "aof-everysec"
		}
		for _, f := range faults {
			t.Run(driver+"/"+f.name, func(t *testing.T) {
				res := runDrill(t, driver, variant, f, rigOptions{rate: 150, producers: 2, payloadSize: 512})
				if res.RecoverySeconds < 0 {
					t.Errorf("consumers did not recover by themselves after %s", f.name)
				}
				if !res.Drained {
					t.Errorf("not drained: %+v", res.Summary)
				}
				if res.Summary.Lost != 0 {
					t.Errorf("LOST %d acked messages (sample %v) after %s", res.Summary.Lost, res.Summary.LostSample, f.name)
				}
				if res.Summary.Acked == 0 {
					t.Error("no message was acked: the drill proved nothing")
				}
			})
		}
	}
}

// TestChaosRedisWithoutPersistence documents what the Redis default does: with
// no AOF a broker kill loses every message still queued. It asserts the loss
// happens, so a future default change shows up as a failing test to review.
func TestChaosRedisWithoutPersistence(t *testing.T) {
	requireChaos(t)
	// The consumer is stopped by a huge handler delay so a backlog builds, then
	// the broker is killed and restarted with the same (empty) state.
	f := fault{name: "kill", hold: 2 * time.Second,
		inject: func(f *fixture) { f.kill() }, heal: func(f *fixture) { f.startAgain() }}
	d := newDocker(t)
	fx := d.start("redis", "none")
	r := newRig(t, fx, rigOptions{rate: 100, producers: 1, payloadSize: 256, concurrency: 2})
	if _, ok := r.waitConsumersRunning(60 * time.Second); !ok {
		t.Fatal("consumers never became running")
	}
	r.handlerDelay.Store(int64(500 * time.Millisecond)) // build a backlog
	r.startProducers()
	time.Sleep(6 * time.Second)
	acked := r.ledger.Summary().Acked
	f.inject(fx)
	time.Sleep(f.hold)
	f.heal(fx)
	if err := fx.waitReady(60 * time.Second); err != nil {
		t.Fatal(err)
	}
	r.handlerDelay.Store(0)
	r.waitConsumersRunning(60 * time.Second)
	r.stopProducers()
	r.waitDrained(30 * time.Second)
	sum := r.ledger.Summary()
	t.Logf("RESULT %s", mustJSON(map[string]any{"driver": "redis", "variant": "none", "acked_before_kill": acked, "summary": sum}))
	writeResult(t, "chaos-redis-none-kill", map[string]any{"acked_before_kill": acked, "summary": sum})
	if acked == 0 {
		t.Fatal("nothing was published before the kill")
	}
	if sum.Lost == 0 {
		t.Errorf("expected loss with appendonly=no (queued messages live only in memory), got none: %+v", sum)
	}
}
