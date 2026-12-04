package eventbus

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// labeledRuntimeRecorder captures labeled runtime metric calls.
type labeledRuntimeRecorder struct {
	noopMetrics
	mu            sync.Mutex
	failures      []string // "outcome:Kind/Name/Group"
	settlements   []string // "decision:outcome:Kind/Name/Group"
	reconnects    []MetricLabels
	saturation    []MetricLabels
	ages          []float64
	stats         []transport.TopologyStats
	policyAborted []MetricLabels
	keyWaits      []float64
	keyWaitLabels []MetricLabels
}

func (r *labeledRuntimeRecorder) IncHandlerFailureLabeled(l MetricLabels, outcome string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failures = append(r.failures, outcome+":"+l.Kind+"/"+l.Name+"/"+l.Group)
}
func (r *labeledRuntimeRecorder) ObserveSettlementLabeled(l MetricLabels, decision, outcome string, _ float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.settlements = append(r.settlements, decision+":"+outcome+":"+l.Kind+"/"+l.Name+"/"+l.Group)
}
func (r *labeledRuntimeRecorder) IncReconnectLabeled(l MetricLabels) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reconnects = append(r.reconnects, l)
}
func (r *labeledRuntimeRecorder) ObserveSaturationLabeled(l MetricLabels, _ float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.saturation = append(r.saturation, l)
}
func (r *labeledRuntimeRecorder) ObserveQueueAgeLabeled(l MetricLabels, s float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.ages = append(r.ages, s)
}
func (r *labeledRuntimeRecorder) ObserveStatsLabeled(l MetricLabels, s transport.TopologyStats) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stats = append(r.stats, s)
}
func (r *labeledRuntimeRecorder) IncPolicyWaitAborted(l MetricLabels) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.policyAborted = append(r.policyAborted, l)
}
func (r *labeledRuntimeRecorder) ObserveKeyWait(l MetricLabels, s float64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.keyWaits = append(r.keyWaits, s)
	r.keyWaitLabels = append(r.keyWaitLabels, l)
}

// legacyWithLabeled implements RuntimeMetrics to verify that LabeledRuntimeMetrics
// takes precedence: a hit on the labeled variant must not also trigger the legacy one.
type legacyWithLabeled struct {
	labeledRuntimeRecorder
	legacyHits int
}

func (m *legacyWithLabeled) IncHandlerFailure(string, string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.legacyHits++
}
func (m *legacyWithLabeled) ObserveSettlement(string, string, string, float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.legacyHits++
}
func (m *legacyWithLabeled) IncReconnect(string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.legacyHits++
}
func (m *legacyWithLabeled) ObserveSaturation(string, float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.legacyHits++
}
func (m *legacyWithLabeled) ObserveQueueAge(string, float64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.legacyHits++
}
func (m *legacyWithLabeled) ObserveStats(string, transport.TopologyStats) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.legacyHits++
}
func (m *legacyWithLabeled) IncComplete(string, string)      {}
func (m *legacyWithLabeled) IncDequeue(string)               {}
func (m *legacyWithLabeled) ObserveDuration(string, float64) {}

func labeledEngine(t *testing.T, m Metrics) *engine {
	t.Helper()
	cfg := DefaultConfig()
	cfg.ProcessTimeout = 50 * time.Millisecond
	cfg.RetryPolicy = ConstantBackoff{}
	cfg.Metrics = m
	e := newEngine(cfg, nil, NewCodec(nil))
	t.Cleanup(e.cancel)
	t.Cleanup(e.workerCancel)
	return e
}

func TestLabeledRuntimeMetricsTakePrecedenceOverLegacy(t *testing.T) {
	m := &legacyWithLabeled{}
	e := labeledEngine(t, m)

	// panic → IncHandlerFailureLabeled, NOT IncHandlerFailure
	d := &attemptDelivery{
		message:       transport.Message{ID: "x", Type: "task", Payload: outcomePayload(t, e, 1, 3)},
		deliveryCount: 1,
	}
	e.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error { panic("boom") }, d, 0)
	m.mu.Lock()
	failures := append([]string(nil), m.failures...)
	hits := m.legacyHits
	m.mu.Unlock()
	if len(failures) != 1 || failures[0] != "panic:task/task/" {
		t.Fatalf("labeled failures = %v, want [panic:task/task/]", failures)
	}
	if hits != 0 {
		t.Fatalf("legacy IncHandlerFailure called %d times, want 0", hits)
	}
}

func TestLabeledHandlerFailureTimeout(t *testing.T) {
	m := &labeledRuntimeRecorder{}
	e := labeledEngine(t, m)
	d := &attemptDelivery{
		message:       transport.Message{ID: "x", Type: "task", Payload: outcomePayload(t, e, 1, 3)},
		deliveryCount: 1,
	}
	e.processDelivery(TaskTopology, "task", "grp", func(ctx context.Context, _ Job) error {
		<-ctx.Done()
		return ctx.Err()
	}, d, 0)
	m.mu.Lock()
	got := append([]string(nil), m.failures...)
	m.mu.Unlock()
	if len(got) != 1 || got[0] != "timeout:task/task/grp" {
		t.Fatalf("labeled failures = %v, want [timeout:task/task/grp]", got)
	}
}

func TestLabeledSettlement(t *testing.T) {
	m := &labeledRuntimeRecorder{}
	e := labeledEngine(t, m)
	labels := MetricLabels{Kind: "task", Name: "task"}
	d := &attemptDelivery{
		message:       transport.Message{ID: "x", Type: "task", Payload: outcomePayload(t, e, 1, 3)},
		deliveryCount: 1,
	}
	e.settleDelivery(d, transport.Decision{Kind: transport.DecisionAck}, labels, "job-1")
	m.mu.Lock()
	got := append([]string(nil), m.settlements...)
	m.mu.Unlock()
	if len(got) != 1 || got[0] != "ack:success:task/task/" {
		t.Fatalf("labeled settlements = %v, want [ack:success:task/task/]", got)
	}
}

// TestPolicyWaitAbortedMetricAndLog checks the metric and log together: when
// policy.wait is aborted, IncPolicyWaitAborted is called and a debug log is
// emitted.
func TestPolicyWaitAbortedMetricAndLog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &labeledRuntimeRecorder{}
		cfg := DefaultConfig()
		cfg.ProcessTimeout = time.Minute
		cfg.RetryPolicy = ConstantBackoff{}
		cfg.Metrics = m
		var debugMsgs []string
		var logMu sync.Mutex
		cfg.Logger = &captureDebugLogger{
			noopLogger: noopLogger{},
			onDebug: func(msg string, _ ...any) {
				logMu.Lock()
				debugMsgs = append(debugMsgs, msg)
				logMu.Unlock()
			},
		}
		e := newEngine(cfg, nil, NewCodec(nil))
		t.Cleanup(e.cancel)
		t.Cleanup(e.workerCancel)

		policy := newProcessingPolicy(Topology{Options: map[string]any{"eventbus.concurrency_key_limit": 1}})
		e.policies[consumerKey{kind: TaskTopology, name: "task"}] = policy
		release, err := policy.keys.acquire(context.Background(), "hot")
		if err != nil {
			t.Fatal(err)
		}
		defer release()

		payloadBytes, _, err2 := NewCodec(nil).EncodeTopology(TaskTopology, "task", 1, 3, WithConcurrencyKey("hot"))
		if err2 != nil {
			t.Fatal(err2)
		}
		d := &metadataDelivery{message: transport.Message{ID: "m", Type: "task", Payload: payloadBytes}}
		done := make(chan struct{})
		go func() {
			defer close(done)
			e.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error { return nil }, d, 0)
		}()
		synctest.Wait()
		e.workerCancel()
		<-done

		m.mu.Lock()
		aborted := append([]MetricLabels(nil), m.policyAborted...)
		m.mu.Unlock()
		if len(aborted) != 1 || aborted[0] != (MetricLabels{Kind: "task", Name: "task"}) {
			t.Fatalf("policyAborted = %v, want [{task task }]", aborted)
		}
		logMu.Lock()
		msgs := append([]string(nil), debugMsgs...)
		logMu.Unlock()
		if len(msgs) == 0 {
			t.Fatal("expected debug log on policy wait abort, got none")
		}
	})
}

// TestKeyWaitMetricRecorded verifies ObserveKeyWait is emitted when a
// concurrency key is used (even with zero wait) and not when there is no key.
func TestKeyWaitMetricRecorded(t *testing.T) {
	m := &labeledRuntimeRecorder{}
	e := labeledEngine(t, m)
	payload := outcomePayload(t, e, 1, 3)
	d := &attemptDelivery{message: transport.Message{ID: "x", Type: "task", Payload: payload}, deliveryCount: 1}
	// No ConcurrencyKey → no ObserveKeyWait
	e.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error { return nil }, d, 0)
	m.mu.Lock()
	waits := append([]float64(nil), m.keyWaits...)
	m.mu.Unlock()
	if len(waits) != 0 {
		t.Fatalf("keyWaits without key = %v, want empty", waits)
	}

	// With ConcurrencyKey → ObserveKeyWait called once.
	payloadBytes, _, err := NewCodec(nil).EncodeTopology(TaskTopology, "task", 1, 3, WithConcurrencyKey("k1"))
	if err != nil {
		t.Fatal(err)
	}
	d2 := &metadataDelivery{message: transport.Message{ID: "y", Type: "task", Payload: payloadBytes}}
	e.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error { return nil }, d2, 0)
	m.mu.Lock()
	waits = append([]float64(nil), m.keyWaits...)
	labels := append([]MetricLabels(nil), m.keyWaitLabels...)
	m.mu.Unlock()
	if len(waits) != 1 {
		t.Fatalf("keyWaits with key = %v, want 1 entry", waits)
	}
	if want := (MetricLabels{Kind: "task", Name: "task"}); labels[0] != want {
		t.Fatalf("keyWait labels = %v, want %v", labels[0], want)
	}
}

// captureDebugLogger wraps noopLogger and captures Debug/DebugAsync calls.
type captureDebugLogger struct {
	noopLogger
	onDebug func(msg string, args ...any)
}

func (l *captureDebugLogger) Debug(msg string, args ...any) {
	if l.onDebug != nil {
		l.onDebug(msg, args...)
	}
}
func (l *captureDebugLogger) DebugAsync(msg string, args ...any) { l.Debug(msg, args...) }
