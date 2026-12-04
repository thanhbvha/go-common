package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

type outcomeRecorder struct {
	noopMetrics
	mu       sync.Mutex
	outcomes []string
	labels   []MetricLabels
	names    []string
}

func (r *outcomeRecorder) ObserveOutcome(name, outcome string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.names = append(r.names, name)
	r.outcomes = append(r.outcomes, outcome)
}

func (r *outcomeRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.outcomes...)
}

type labeledOutcomeRecorder struct{ outcomeRecorder }

func (r *labeledOutcomeRecorder) ObserveOutcomeLabeled(l MetricLabels, outcome string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.labels = append(r.labels, l)
	r.outcomes = append(r.outcomes, outcome)
}

func outcomeEngine(t *testing.T, m Metrics, mutate func(*Config)) *engine {
	t.Helper()
	cfg := DefaultConfig()
	cfg.ProcessTimeout = 50 * time.Millisecond
	cfg.RetryPolicy = ConstantBackoff{}
	cfg.Metrics = m
	if mutate != nil {
		mutate(&cfg)
	}
	e := newEngine(cfg, nil, NewCodec(nil))
	t.Cleanup(e.cancel)
	t.Cleanup(e.workerCancel)
	return e
}

func outcomePayload(t *testing.T, e *engine, attempt, maxAttempts int) []byte {
	t.Helper()
	payload, _, err := e.codec.EncodeTopology(TaskTopology, "task", attempt, maxAttempts)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func TestProcessDeliveryReportsOneOutcomePerDelivery(t *testing.T) {
	tests := []struct {
		name        string
		attempt     int
		maxAttempts int
		handler     Handler
		want        string
	}{
		{"success", 1, 3, func(context.Context, Job) error { return nil }, OutcomeSuccess},
		{"skip", 1, 3, func(context.Context, Job) error { return MarkSkip("done") }, OutcomeSkip},
		{"retry", 1, 3, func(context.Context, Job) error { return errors.New("boom") }, OutcomeRetry},
		{"retry after", 1, 3, func(context.Context, Job) error { return MarkRetryAfter(errors.New("later"), time.Second) }, OutcomeRetry},
		{"permanent", 1, 3, func(context.Context, Job) error { return MarkPermanent(errors.New("bad")) }, OutcomePermanent},
		{"exhausted", 3, 3, func(context.Context, Job) error { return errors.New("boom") }, OutcomeExhausted},
		{"panic", 1, 3, func(context.Context, Job) error { panic("x") }, OutcomePanic},
		{"timeout", 1, 3, func(ctx context.Context, _ Job) error { <-ctx.Done(); return nil }, OutcomeTimeout},
		{"poison", 5, 3, func(context.Context, Job) error { return nil }, OutcomePoison},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m := &outcomeRecorder{}
			e := outcomeEngine(t, m, nil)
			d := &attemptDelivery{
				message:       transport.Message{ID: "job-id", Type: "task", Payload: outcomePayload(t, e, tt.attempt, tt.maxAttempts)},
				deliveryCount: tt.attempt,
			}
			e.processDelivery(TaskTopology, "task", "", tt.handler, d, 0)
			if got := m.snapshot(); len(got) != 1 || got[0] != tt.want {
				t.Fatalf("outcomes = %v, want [%s]", got, tt.want)
			}
		})
	}
}

func TestProcessDeliveryReportsRejectionOutcomes(t *testing.T) {
	handler := func(context.Context, Job) error { return nil }
	t.Run("decode_error", func(t *testing.T) {
		m := &outcomeRecorder{}
		e := outcomeEngine(t, m, nil)
		d := &attemptDelivery{message: transport.Message{ID: "x", Payload: []byte("not json")}, deliveryCount: 1}
		e.processDelivery(TaskTopology, "task", "", handler, d, 0)
		if got := m.snapshot(); len(got) != 1 || got[0] != OutcomeDecodeError {
			t.Fatalf("outcomes = %v", got)
		}
	})
	t.Run("misrouted envelope", func(t *testing.T) {
		m := &outcomeRecorder{}
		e := outcomeEngine(t, m, nil)
		d := &attemptDelivery{message: transport.Message{ID: "x", Payload: outcomePayload(t, e, 1, 3)}, deliveryCount: 1}
		e.processDelivery(TaskTopology, "other", "", handler, d, 0)
		if got := m.snapshot(); len(got) != 1 || got[0] != OutcomeDecodeError {
			t.Fatalf("outcomes = %v", got)
		}
	})
	t.Run("oversize", func(t *testing.T) {
		m := &outcomeRecorder{}
		e := outcomeEngine(t, m, func(c *Config) { c.MaxPayloadBytes = 4 })
		d := &attemptDelivery{message: transport.Message{ID: "x", Payload: []byte("0123456789")}, deliveryCount: 1}
		e.processDelivery(TaskTopology, "task", "", handler, d, 0)
		if got := m.snapshot(); len(got) != 1 || got[0] != OutcomeOversize {
			t.Fatalf("outcomes = %v", got)
		}
	})
}

type failingSettleDelivery struct{ attemptDelivery }

func (*failingSettleDelivery) Settle(context.Context, transport.Decision) error {
	return errors.New("broker down")
}

func TestFailedSettlementReportsNoOutcome(t *testing.T) {
	m := &outcomeRecorder{}
	e := outcomeEngine(t, m, nil)
	d := &failingSettleDelivery{attemptDelivery{
		message:       transport.Message{ID: "x", Type: "task", Payload: outcomePayload(t, e, 1, 3)},
		deliveryCount: 1,
	}}
	e.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error { return nil }, d, 0)
	if got := m.snapshot(); len(got) != 0 {
		t.Fatalf("outcomes = %v, want none", got)
	}
}

func TestEarlyReturnsReportOutcome(t *testing.T) {
	t.Run("lease_lost before processing", func(t *testing.T) {
		m := &outcomeRecorder{}
		e := outcomeEngine(t, m, nil)
		d := &leaseTestDelivery{metadataDelivery: metadataDelivery{message: transport.Message{Payload: outcomePayload(t, e, 1, 3)}}, failAt: 1}
		e.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error { return nil }, d, 0)
		if got := m.snapshot(); len(got) != 1 || got[0] != OutcomeLeaseLost {
			t.Fatalf("outcomes = %v", got)
		}
	})
	t.Run("lease_lost during handler", func(t *testing.T) {
		m := &outcomeRecorder{}
		e := outcomeEngine(t, m, nil)
		d := &leaseTestDelivery{metadataDelivery: metadataDelivery{message: transport.Message{Payload: outcomePayload(t, e, 1, 3)}}, failAt: 2}
		e.processDelivery(TaskTopology, "task", "", func(ctx context.Context, _ Job) error { <-ctx.Done(); return nil }, d, 0)
		if got := m.snapshot(); len(got) != 1 || got[0] != OutcomeLeaseLost {
			t.Fatalf("outcomes = %v", got)
		}
	})
	t.Run("shutdown during handler", func(t *testing.T) {
		m := &outcomeRecorder{}
		e := outcomeEngine(t, m, func(c *Config) { c.ProcessTimeout = time.Minute })
		d := &attemptDelivery{message: transport.Message{ID: "x", Type: "task", Payload: outcomePayload(t, e, 1, 3)}, deliveryCount: 1}
		e.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error {
			e.workerCancel()
			return nil
		}, d, 0)
		if got := m.snapshot(); len(got) != 1 || got[0] != OutcomeShutdown {
			t.Fatalf("outcomes = %v", got)
		}
	})
	t.Run("abandoned when key wait is cancelled", func(t *testing.T) {
		m := &outcomeRecorder{}
		e := outcomeEngine(t, m, nil)
		policy := newProcessingPolicy(Topology{Options: map[string]any{"eventbus.concurrency_key_limit": 1}})
		e.policies[consumerKey{kind: TaskTopology, name: "task"}] = policy
		release, err := policy.keys.acquire(context.Background(), "hot")
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		_, env, err := NewCodec(nil).EncodeTopology(TaskTopology, "task", 1, 3, WithConcurrencyKey("hot"))
		if err != nil {
			t.Fatal(err)
		}
		payload, err := json.Marshal(env)
		if err != nil {
			t.Fatal(err)
		}
		d := &metadataDelivery{message: transport.Message{ID: "m", Type: "task", Payload: payload}}
		done := make(chan struct{})
		go func() {
			defer close(done)
			e.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error { return nil }, d, 0)
		}()
		time.Sleep(20 * time.Millisecond)
		e.workerCancel()
		<-done
		if got := m.snapshot(); len(got) != 1 || got[0] != OutcomeAbandoned {
			t.Fatalf("outcomes = %v", got)
		}
	})
}

func TestLabeledMetricsTakePrecedence(t *testing.T) {
	m := &labeledOutcomeRecorder{}
	e := outcomeEngine(t, m, nil)
	d := &attemptDelivery{message: transport.Message{ID: "x", Type: "task", Payload: outcomePayload(t, e, 1, 3)}, deliveryCount: 1}
	e.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error { return nil }, d, 0)
	if len(m.labels) != 1 || m.labels[0] != (MetricLabels{Kind: "task", Name: "task"}) {
		t.Fatalf("labels = %+v", m.labels)
	}
	if len(m.names) != 0 {
		t.Fatalf("legacy ObserveOutcome called alongside labeled: %v", m.names)
	}
}

func TestLegacyOutcomeNameJoinsSubscriber(t *testing.T) {
	m := &outcomeRecorder{}
	e := outcomeEngine(t, m, nil)
	e.observeOutcome(MetricLabels{Kind: "event", Name: "a_b", Group: "c"}, OutcomeSuccess)
	e.observeOutcome(MetricLabels{Kind: "event", Name: "a", Group: "b_c"}, OutcomeSuccess)
	if len(m.names) != 2 || m.names[0] != m.names[1] {
		t.Fatalf("expected the documented legacy collision, got %v", m.names)
	}
}

type panickingOutcomeMetrics struct{ noopMetrics }

func (panickingOutcomeMetrics) ObserveOutcome(string, string) { panic("metrics") }

func TestOutcomeMetricPanicDoesNotChangeDelivery(t *testing.T) {
	e := outcomeEngine(t, panickingOutcomeMetrics{}, nil)
	d := &attemptDelivery{message: transport.Message{ID: "x", Type: "task", Payload: outcomePayload(t, e, 1, 3)}, deliveryCount: 1}
	e.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error { return nil }, d, 0)
	if d.acks != 1 {
		t.Fatalf("acks = %d, want 1", d.acks)
	}
}
