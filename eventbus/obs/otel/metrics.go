// Package otel adapts EventBus metrics and tracing to OpenTelemetry. It lives
// in its own subpackage so the eventbus core does not depend on OpenTelemetry.
//
// Metric and attribute names are stable: dashboards/grafana-eventbus.json and
// dashboards/alerts.yaml are written against them.
package otel

import (
	"context"
	"errors"

	"github.com/thanhbvha/go-common/v2/eventbus"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
	otelapi "go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

const scope = "github.com/thanhbvha/go-common/v2/eventbus"

// Metrics implements eventbus.Metrics, eventbus.LabeledMetrics and
// eventbus.LabeledRuntimeMetrics. Every method is concurrency-safe and does
// not block.
//
// The four base Metrics methods only receive the joined legacy name
// (name_subscriber), so their eventbus.topology attribute holds that joined
// name. Labeled methods set eventbus.kind, eventbus.topology (the topology
// name alone) and, for subscribers, eventbus.group; a name containing "_"
// cannot collide there. Sum by eventbus_topology when mixing both.
type Metrics struct {
	meter           metric.Meter
	publish         metric.Int64Counter
	delivery        metric.Int64Counter
	completion      metric.Int64Counter
	handlerDuration metric.Float64Histogram
	outcome         metric.Int64Counter
	handlerFailure  metric.Int64Counter
	settlement      metric.Float64Histogram
	reconnect       metric.Int64Counter
	saturation      metric.Float64Histogram
	queueAge        metric.Float64Histogram
	stats           metric.Int64Gauge
	statsOldestAge  metric.Float64Gauge
	policyAborted   metric.Int64Counter
	keyWait         metric.Float64Histogram
	consumerState   metric.Int64ObservableGauge
	consumerAbandon metric.Int64ObservableGauge
}

var (
	_ eventbus.Metrics               = (*Metrics)(nil)
	_ eventbus.LabeledMetrics        = (*Metrics)(nil)
	_ eventbus.LabeledRuntimeMetrics = (*Metrics)(nil)
)

// NewMetrics registers the EventBus instruments on mp (the global
// MeterProvider when mp is nil).
func NewMetrics(mp metric.MeterProvider) (*Metrics, error) {
	if mp == nil {
		mp = otelapi.GetMeterProvider()
	}
	meter := mp.Meter(scope)
	m := &Metrics{meter: meter}
	var errs []error
	counter := func(name string) metric.Int64Counter {
		c, err := meter.Int64Counter(name)
		errs = append(errs, err)
		return c
	}
	hist := func(name string) metric.Float64Histogram {
		h, err := meter.Float64Histogram(name, metric.WithUnit("s"))
		errs = append(errs, err)
		return h
	}
	m.publish = counter("eventbus.publish")
	m.delivery = counter("eventbus.delivery")
	m.completion = counter("eventbus.completion")
	m.handlerDuration = hist("eventbus.handler.duration")
	m.outcome = counter("eventbus.delivery.outcome")
	m.handlerFailure = counter("eventbus.handler.failure")
	m.settlement = hist("eventbus.settlement.duration")
	m.reconnect = counter("eventbus.reconnect")
	m.saturation = hist("eventbus.saturation.duration")
	m.queueAge = hist("eventbus.queue.age")
	m.policyAborted = counter("eventbus.policy_wait.aborted")
	m.keyWait = hist("eventbus.key_wait.duration")
	var err error
	m.stats, err = meter.Int64Gauge("eventbus.topology.messages")
	errs = append(errs, err)
	m.statsOldestAge, err = meter.Float64Gauge("eventbus.topology.oldest.age", metric.WithUnit("s"))
	errs = append(errs, err)
	m.consumerState, err = meter.Int64ObservableGauge("eventbus.consumer.state")
	errs = append(errs, err)
	m.consumerAbandon, err = meter.Int64ObservableGauge("eventbus.consumer.abandoned_handlers")
	errs = append(errs, err)
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return m, nil
}

func kv(k, v string) attribute.KeyValue { return attribute.String(k, v) }

func topo(name string) metric.MeasurementOption {
	return metric.WithAttributes(kv("eventbus.topology", name))
}

func labelOpt(l eventbus.MetricLabels, extra ...attribute.KeyValue) metric.MeasurementOption {
	attrs := append(make([]attribute.KeyValue, 0, 3+len(extra)), kv("eventbus.kind", l.Kind), kv("eventbus.topology", l.Name))
	if l.Group != "" {
		attrs = append(attrs, kv("eventbus.group", l.Group))
	}
	return metric.WithAttributes(append(attrs, extra...)...)
}

func (m *Metrics) IncEnqueue(name, status string) {
	m.publish.Add(context.Background(), 1, topo(name), metric.WithAttributes(kv("eventbus.outcome", status)))
}

func (m *Metrics) IncDequeue(name string) { m.delivery.Add(context.Background(), 1, topo(name)) }

func (m *Metrics) IncComplete(name, status string) {
	m.completion.Add(context.Background(), 1, topo(name), metric.WithAttributes(kv("eventbus.decision", status)))
}

func (m *Metrics) ObserveDuration(name string, seconds float64) {
	m.handlerDuration.Record(context.Background(), seconds, topo(name))
}

func (m *Metrics) ObserveOutcomeLabeled(l eventbus.MetricLabels, outcome string) {
	m.outcome.Add(context.Background(), 1, labelOpt(l, kv("eventbus.outcome", outcome)))
}

func (m *Metrics) IncHandlerFailureLabeled(l eventbus.MetricLabels, outcome string) {
	m.handlerFailure.Add(context.Background(), 1, labelOpt(l, kv("eventbus.outcome", outcome)))
}

func (m *Metrics) ObserveSettlementLabeled(l eventbus.MetricLabels, decision, outcome string, seconds float64) {
	m.settlement.Record(context.Background(), seconds, labelOpt(l, kv("eventbus.decision", decision), kv("eventbus.outcome", outcome)))
}

func (m *Metrics) IncReconnectLabeled(l eventbus.MetricLabels) {
	m.reconnect.Add(context.Background(), 1, labelOpt(l))
}

func (m *Metrics) ObserveSaturationLabeled(l eventbus.MetricLabels, seconds float64) {
	m.saturation.Record(context.Background(), seconds, labelOpt(l))
}

func (m *Metrics) ObserveQueueAgeLabeled(l eventbus.MetricLabels, seconds float64) {
	m.queueAge.Record(context.Background(), seconds, labelOpt(l))
}

func (m *Metrics) IncPolicyWaitAborted(l eventbus.MetricLabels) {
	m.policyAborted.Add(context.Background(), 1, labelOpt(l))
}

func (m *Metrics) ObserveKeyWait(l eventbus.MetricLabels, seconds float64) {
	m.keyWait.Record(context.Background(), seconds, labelOpt(l))
}

// ObserveStatsLabeled records one gauge point per state. lag is omitted when
// the driver cannot measure it (unknown is not zero), as is the oldest age.
func (m *Metrics) ObserveStatsLabeled(l eventbus.MetricLabels, s transport.TopologyStats) {
	ctx := context.Background()
	rec := func(state string, v int64) {
		m.stats.Record(ctx, v, labelOpt(l, kv("eventbus.state", state)))
	}
	rec("pending", s.Pending)
	rec("in_flight", s.InFlight)
	rec("delayed", s.Delayed)
	rec("dlq", s.DLQ)
	if s.LagKnown {
		rec("lag", s.Lag)
	}
	if s.OldestAgeKnown {
		m.statsOldestAge.Record(ctx, s.OldestAge.Seconds(), labelOpt(l))
	}
}

var consumerStates = []eventbus.ConsumerState{
	eventbus.ConsumerStarting, eventbus.ConsumerRunning, eventbus.ConsumerReconnecting,
	eventbus.ConsumerPaused, eventbus.ConsumerStoppedPanicStorm, eventbus.ConsumerStopped,
}

// RegisterBus exports eventbus.consumer.state (1 for the current state, 0 for
// every other, so "not running" is queryable) and
// eventbus.consumer.abandoned_handlers for every consumer of b, sampled at each
// collection. Call Unregister on the result before closing the Bus. It returns
// eventbus.ErrNotSupported when b has no health reporting.
func (m *Metrics) RegisterBus(b eventbus.Bus) (metric.Registration, error) {
	if _, err := eventbus.StatusOf(b); err != nil {
		return nil, err
	}
	return m.meter.RegisterCallback(func(ctx context.Context, o metric.Observer) error {
		statuses, err := eventbus.StatusOf(b)
		if err != nil {
			return err
		}
		for _, st := range statuses {
			l := eventbus.MetricLabels{Kind: st.Kind.String(), Name: st.Name, Group: st.Group}
			for _, state := range consumerStates {
				v := int64(0)
				if st.State == state {
					v = 1
				}
				o.ObserveInt64(m.consumerState, v, labelOpt(l, kv("eventbus.state", state.String())))
			}
			o.ObserveInt64(m.consumerAbandon, int64(st.Abandoned), labelOpt(l))
		}
		return nil
	}, m.consumerState, m.consumerAbandon)
}
