package otel_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
	"github.com/thanhbvha/go-common/v2/eventbus/driver/memory"
	obsotel "github.com/thanhbvha/go-common/v2/eventbus/obs/otel"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
	otelapi "go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func newMetrics(t *testing.T) (*obsotel.Metrics, *sdkmetric.ManualReader) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	m, err := obsotel.NewMetrics(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	if err != nil {
		t.Fatal(err)
	}
	return m, reader
}

func collect(t *testing.T, r *sdkmetric.ManualReader) map[string]metricdata.Metrics {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := r.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	out := map[string]metricdata.Metrics{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			out[m.Name] = m
		}
	}
	return out
}

func attrsOf(set attribute.Set) map[string]string {
	out := map[string]string{}
	for _, kv := range set.ToSlice() {
		out[string(kv.Key)] = kv.Value.AsString()
	}
	return out
}

func sumPoints(t *testing.T, m metricdata.Metrics) []metricdata.DataPoint[int64] {
	t.Helper()
	s, ok := m.Data.(metricdata.Sum[int64])
	if !ok {
		t.Fatalf("%s: data is %T, want Sum[int64]", m.Name, m.Data)
	}
	return s.DataPoints
}

func TestLabeledMetricsKeepNamesApartAndCarryGroup(t *testing.T) {
	m, r := newMetrics(t)
	// "a_b"+"c" and "a"+"b_c" join to the same legacy name; labels must not.
	m.ObserveOutcomeLabeled(eventbus.MetricLabels{Kind: "event", Name: "a_b", Group: "c"}, eventbus.OutcomeRetry)
	m.ObserveOutcomeLabeled(eventbus.MetricLabels{Kind: "event", Name: "a", Group: "b_c"}, eventbus.OutcomeRetry)
	m.ObserveOutcomeLabeled(eventbus.MetricLabels{Kind: "task", Name: "t"}, eventbus.OutcomeSuccess)
	pts := sumPoints(t, collect(t, r)["eventbus.delivery.outcome"])
	if len(pts) != 3 {
		t.Fatalf("points = %d, want 3 distinct series", len(pts))
	}
	for _, p := range pts {
		a := attrsOf(p.Attributes)
		if want := map[string]string{"task": eventbus.OutcomeSuccess, "event": eventbus.OutcomeRetry}[a["eventbus.kind"]]; a["eventbus.outcome"] != want {
			t.Errorf("series %v: outcome attribute = %q, want %q", a, a["eventbus.outcome"], want)
		}
		if a["eventbus.kind"] == "task" {
			if _, has := a["eventbus.group"]; has {
				t.Errorf("task series has a group attribute: %v", a)
			}
		} else if a["eventbus.group"] == "" {
			t.Errorf("event series lacks group: %v", a)
		}
	}
}

func TestStatsOmitUnknownLagAndAge(t *testing.T) {
	m, r := newMetrics(t)
	l := eventbus.MetricLabels{Kind: "task", Name: "t"}
	m.ObserveStatsLabeled(l, transport.TopologyStats{Pending: 3, DLQ: 2})
	got := collect(t, r)
	g := got["eventbus.topology.messages"].Data.(metricdata.Gauge[int64])
	states := map[string]int64{}
	for _, p := range g.DataPoints {
		states[attrsOf(p.Attributes)["eventbus.state"]] = p.Value
	}
	if states["pending"] != 3 || states["dlq"] != 2 {
		t.Fatalf("states = %v", states)
	}
	if _, has := states["lag"]; has {
		t.Error("lag reported although LagKnown=false (unknown is not zero)")
	}
	if _, has := got["eventbus.topology.oldest.age"]; has {
		t.Error("oldest age reported although OldestAgeKnown=false")
	}
	m.ObserveStatsLabeled(l, transport.TopologyStats{Lag: 5, LagKnown: true, OldestAge: 2 * time.Second, OldestAgeKnown: true})
	got = collect(t, r)
	if age := got["eventbus.topology.oldest.age"].Data.(metricdata.Gauge[float64]).DataPoints[0].Value; age != 2 {
		t.Errorf("oldest age = %v, want 2", age)
	}
}

func TestEveryDocumentedMetricIsEmitted(t *testing.T) {
	m, r := newMetrics(t)
	l := eventbus.MetricLabels{Kind: "task", Name: "t"}
	m.IncEnqueue("t", "success")
	m.IncDequeue("t")
	m.IncComplete("t", "ack")
	m.ObserveDuration("t", .1)
	m.ObserveOutcomeLabeled(l, eventbus.OutcomeSuccess)
	m.IncHandlerFailureLabeled(l, "panic")
	m.ObserveSettlementLabeled(l, "ack", "error", .1)
	m.IncReconnectLabeled(l)
	m.ObserveSaturationLabeled(l, .1)
	m.ObserveQueueAgeLabeled(l, .1)
	m.IncPolicyWaitAborted(l)
	m.ObserveKeyWait(l, .1)
	m.ObserveStatsLabeled(l, transport.TopologyStats{LagKnown: true, OldestAgeKnown: true})
	got := collect(t, r)
	for _, name := range []string{
		"eventbus.publish", "eventbus.delivery", "eventbus.completion", "eventbus.handler.duration",
		"eventbus.delivery.outcome", "eventbus.handler.failure", "eventbus.settlement.duration",
		"eventbus.reconnect", "eventbus.saturation.duration", "eventbus.queue.age",
		"eventbus.policy_wait.aborted", "eventbus.key_wait.duration",
		"eventbus.topology.messages", "eventbus.topology.oldest.age",
	} {
		if _, ok := got[name]; !ok {
			t.Errorf("metric %q not emitted", name)
		}
	}
}

func TestRegisterBusExportsConsumerStateAndAbandoned(t *testing.T) {
	m, r := newMetrics(t)
	cfg := eventbus.DefaultConfig()
	cfg.Metrics = m
	bus, err := eventbus.Open(cfg, eventbus.WithTransport(memory.New()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bus.Close(context.Background()) })
	if err := bus.DeclareTask("t"); err != nil {
		t.Fatal(err)
	}
	if err := bus.HandleTask("t", func(context.Context, eventbus.Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := eventbus.StartReadyOf(bus, context.Background()); err != nil {
		t.Fatal(err)
	}
	reg, err := m.RegisterBus(bus)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Unregister() })

	got := collect(t, r)
	g := got["eventbus.consumer.state"].Data.(metricdata.Gauge[int64])
	if len(g.DataPoints) != 6 {
		t.Fatalf("state points = %d, want one per state (6)", len(g.DataPoints))
	}
	for _, p := range g.DataPoints {
		a := attrsOf(p.Attributes)
		want := int64(0)
		if a["eventbus.state"] == "running" {
			want = 1
		}
		if p.Value != want || a["eventbus.topology"] != "t" || a["eventbus.kind"] != "task" {
			t.Errorf("point %v = %d, want %d", a, p.Value, want)
		}
	}
	if ab := got["eventbus.consumer.abandoned_handlers"].Data.(metricdata.Gauge[int64]).DataPoints; len(ab) != 1 || ab[0].Value != 0 {
		t.Errorf("abandoned = %v", ab)
	}
}

type noHealthBus struct{ eventbus.Bus }

func TestRegisterBusWithoutHealthReportingIsNotSupported(t *testing.T) {
	m, _ := newMetrics(t)
	_, err := m.RegisterBus(noHealthBus{})
	if !errors.Is(err, eventbus.ErrNotSupported) {
		t.Fatalf("err = %v, want ErrNotSupported", err)
	}
}

func TestTracerLinksPublishToProcessAcrossHeaders(t *testing.T) {
	prev := otelapi.GetTextMapPropagator()
	otelapi.SetTextMapPropagator(propagation.TraceContext{})
	t.Cleanup(func() { otelapi.SetTextMapPropagator(prev) })

	rec := tracetest.NewSpanRecorder()
	tr := obsotel.NewTracer(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec)))

	pubCtx, endPub := tr.Start(context.Background(), "eventbus.publish", nil)
	headers := eventbus.Headers{}
	tr.Inject(pubCtx, headers)
	if headers["traceparent"] == "" {
		t.Fatal("Inject wrote no traceparent")
	}
	procCtx, endProc := tr.Start(context.Background(), "eventbus.process", headers)
	tr.RecordEvent(procCtx, "outcome", map[string]string{"z": "2", "a": "1"})
	endProc()
	endPub()

	spans := rec.Ended()
	if len(spans) != 2 {
		t.Fatalf("spans = %d", len(spans))
	}
	proc, pub := spans[0], spans[1]
	if proc.SpanContext().TraceID() != pub.SpanContext().TraceID() || proc.Parent().SpanID() != pub.SpanContext().SpanID() {
		t.Error("process span does not continue the publisher's trace")
	}
	if pub.SpanKind().String() != "producer" || proc.SpanKind().String() != "consumer" {
		t.Errorf("kinds = %v / %v", pub.SpanKind(), proc.SpanKind())
	}
	ev := proc.Events()
	if len(ev) != 1 || len(ev[0].Attributes) != 2 || string(ev[0].Attributes[0].Key) != "eventbus.a" {
		t.Errorf("events = %+v, want attributes eventbus.a, eventbus.z in order", ev)
	}
}

type fakeHealthBus struct {
	eventbus.Bus
	statuses []eventbus.ConsumerStatus
}

func (f fakeHealthBus) Status(context.Context) ([]eventbus.ConsumerStatus, error) {
	return f.statuses, nil
}
func (f fakeHealthBus) Ready(context.Context) error { return nil }

func TestRegisterBusExportsAbandonedPerConsumer(t *testing.T) {
	m, r := newMetrics(t)
	reg, err := m.RegisterBus(fakeHealthBus{statuses: []eventbus.ConsumerStatus{
		{Kind: eventbus.EventTopology, Name: "e", Group: "g", State: eventbus.ConsumerReconnecting, Abandoned: 3},
	}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reg.Unregister() })
	got := collect(t, r)
	ab := got["eventbus.consumer.abandoned_handlers"].Data.(metricdata.Gauge[int64]).DataPoints
	if len(ab) != 1 || ab[0].Value != 3 || attrsOf(ab[0].Attributes)["eventbus.group"] != "g" {
		t.Fatalf("abandoned = %+v, want 3 for event e/g", ab)
	}
	for _, p := range got["eventbus.consumer.state"].Data.(metricdata.Gauge[int64]).DataPoints {
		a := attrsOf(p.Attributes)
		if (a["eventbus.state"] == "reconnecting") != (p.Value == 1) {
			t.Errorf("state %s = %d while the consumer is reconnecting", a["eventbus.state"], p.Value)
		}
	}
}
