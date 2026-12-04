package eventbus

import (
	"context"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// Logger is the standard logging interface required by the Event Bus.
// It matches the shape of go-common/logger.
type Logger interface {
	Debug(msg string, args ...any)
	Info(msg string, args ...any)
	Warn(msg string, args ...any)
	Error(msg string, args ...any)
	DebugAsync(msg string, args ...any)
	InfoAsync(msg string, args ...any)
	WarnAsync(msg string, args ...any)
	ErrorAsync(msg string, args ...any)
}

// Tracer defines the interface for tracing job execution.
type Tracer interface {
	// Start starts a new span. Returns context with span and a function to end it.
	Start(ctx context.Context, operationName string, carrier Headers) (context.Context, func())
}

// Metrics defines the interface for collecting operational metrics.
type Metrics interface {
	IncEnqueue(jobType string, status string) // status: "success", "error", "duplicate"
	IncDequeue(jobType string)
	IncComplete(jobType string, status string) // status: "ack", "retry", "dlq"
	ObserveDuration(jobType string, d float64)
}

// RuntimeMetrics is an optional extension to Metrics. Implementations must be
// concurrency-safe and nonblocking. Labels are registered topology/subscriber
// names and fixed outcomes; payloads, IDs and headers are never metric labels.
type RuntimeMetrics interface {
	IncHandlerFailure(jobType, outcome string)                            // timeout, panic
	ObserveSettlement(jobType, decision, outcome string, seconds float64) // success, error
	IncReconnect(jobType string)
	ObserveSaturation(jobType string, seconds float64)
	ObserveQueueAge(jobType string, seconds float64) // current delivery age since ready time
	ObserveStats(jobType string, stats transport.TopologyStats)
}

// Delivery outcomes reported through OutcomeMetrics and LabeledMetrics. Each
// dequeued delivery reports at most one outcome, and none when its settlement
// fails (ObserveSettlement already reports that).
const (
	OutcomeSuccess     = "success"      // handler returned nil, acked
	OutcomeSkip        = "skip"         // handler returned SkipError, acked
	OutcomeRetry       = "retry"        // scheduled for another attempt
	OutcomePermanent   = "permanent"    // PermanentError, dead-lettered
	OutcomeExhausted   = "exhausted"    // max attempts reached, dead-lettered
	OutcomeTimeout     = "timeout"      // ProcessTimeout elapsed without a handler-chosen outcome
	OutcomePanic       = "panic"        // handler panicked
	OutcomePoison      = "poison"       // attempt count already beyond the limit
	OutcomeDecodeError = "decode_error" // malformed or misrouted envelope
	OutcomeOversize    = "oversize"     // payload above the size limit
	OutcomeAbandoned   = "abandoned"    // key/rate wait aborted, left for redelivery
	OutcomeLeaseLost   = "lease_lost"   // lease unavailable or lost, left for redelivery
	OutcomeShutdown    = "shutdown"     // forced shutdown, left for redelivery
	OutcomeEncodeError = "encode_error" // retry envelope could not be encoded, left for redelivery
)

// MetricLabels identify a consumer without joining names, so a topology or
// subscriber name containing "_" cannot collide with another consumer.
// Kind is "task" or "event"; Group is empty for tasks.
type MetricLabels struct {
	Kind  string
	Name  string
	Group string
}

func (l MetricLabels) legacyName() string { return metricsName(l.Name, l.Group) }

// OutcomeMetrics is an optional extension to Metrics. name is the legacy
// joined name used by the other Metrics methods. Implementations must be
// concurrency-safe and nonblocking.
type OutcomeMetrics interface {
	ObserveOutcome(name, outcome string)
}

// LabeledMetrics is an optional extension to Metrics. When implemented, the
// core reports outcomes here instead of OutcomeMetrics.
type LabeledMetrics interface {
	ObserveOutcomeLabeled(labels MetricLabels, outcome string)
}

// LabeledRuntimeMetrics is an optional extension to RuntimeMetrics. When
// implemented, the core reports runtime events with structured labels instead
// of the joined legacy name. All methods must be concurrency-safe and
// nonblocking. Payloads, IDs and headers are never metric labels.
//
// A single Metrics implementation may satisfy both RuntimeMetrics and
// LabeledRuntimeMetrics; the engine uses LabeledRuntimeMetrics when available.
type LabeledRuntimeMetrics interface {
	// IncHandlerFailureLabeled replaces IncHandlerFailure; outcome is "timeout" or "panic".
	IncHandlerFailureLabeled(labels MetricLabels, outcome string)
	// ObserveSettlementLabeled replaces ObserveSettlement; outcome is "success" or "error".
	ObserveSettlementLabeled(labels MetricLabels, decision, outcome string, seconds float64)
	// IncReconnectLabeled replaces IncReconnect.
	IncReconnectLabeled(labels MetricLabels)
	// ObserveSaturationLabeled replaces ObserveSaturation.
	ObserveSaturationLabeled(labels MetricLabels, seconds float64)
	// ObserveQueueAgeLabeled replaces ObserveQueueAge.
	ObserveQueueAgeLabeled(labels MetricLabels, seconds float64)
	// ObserveStatsLabeled replaces ObserveStats.
	ObserveStatsLabeled(labels MetricLabels, stats transport.TopologyStats)
	// IncPolicyWaitAborted is called when a concurrency-key or rate-limit wait
	// is cancelled before the handler could start. outcome is "abandoned".
	IncPolicyWaitAborted(labels MetricLabels)
	// ObserveKeyWait records how long a delivery waited for a concurrency key.
	ObserveKeyWait(labels MetricLabels, seconds float64)
}

func (e *engine) observeOutcome(labels MetricLabels, outcome string) {
	if metrics, ok := e.cfg.Metrics.(LabeledMetrics); ok {
		safeRuntimeMetric(func() { metrics.ObserveOutcomeLabeled(labels, outcome) })
		return
	}
	if metrics, ok := e.cfg.Metrics.(OutcomeMetrics); ok {
		safeRuntimeMetric(func() { metrics.ObserveOutcome(labels.legacyName(), outcome) })
	}
}

// observeHandlerFailure reports a handler timeout or panic to metrics. It
// prefers LabeledRuntimeMetrics over RuntimeMetrics.
func (e *engine) observeHandlerFailure(labels MetricLabels, outcome string) {
	if m, ok := e.cfg.Metrics.(LabeledRuntimeMetrics); ok {
		safeRuntimeMetric(func() { m.IncHandlerFailureLabeled(labels, outcome) })
		return
	}
	if m, ok := e.cfg.Metrics.(RuntimeMetrics); ok {
		safeRuntimeMetric(func() { m.IncHandlerFailure(labels.legacyName(), outcome) })
	}
}

// observeSettlement reports a settlement result to metrics.
func (e *engine) observeSettlement(labels MetricLabels, decision, outcome string, seconds float64) {
	if m, ok := e.cfg.Metrics.(LabeledRuntimeMetrics); ok {
		safeRuntimeMetric(func() { m.ObserveSettlementLabeled(labels, decision, outcome, seconds) })
		return
	}
	if m, ok := e.cfg.Metrics.(RuntimeMetrics); ok {
		safeRuntimeMetric(func() { m.ObserveSettlement(labels.legacyName(), decision, outcome, seconds) })
	}
}

// observeReconnect reports a consumer reconnect to metrics.
func (e *engine) observeReconnect(labels MetricLabels) {
	if m, ok := e.cfg.Metrics.(LabeledRuntimeMetrics); ok {
		safeRuntimeMetric(func() { m.IncReconnectLabeled(labels) })
		return
	}
	if m, ok := e.cfg.Metrics.(RuntimeMetrics); ok {
		safeRuntimeMetric(func() { m.IncReconnect(labels.legacyName()) })
	}
}

// observeSaturation reports intake saturation to metrics.
func (e *engine) observeSaturation(labels MetricLabels, seconds float64) {
	if m, ok := e.cfg.Metrics.(LabeledRuntimeMetrics); ok {
		safeRuntimeMetric(func() { m.ObserveSaturationLabeled(labels, seconds) })
		return
	}
	if m, ok := e.cfg.Metrics.(RuntimeMetrics); ok {
		safeRuntimeMetric(func() { m.ObserveSaturation(labels.legacyName(), seconds) })
	}
}

// observePolicyWaitAborted reports that a concurrency-key/rate-limit wait was
// cancelled before the handler could start.
func (e *engine) observePolicyWaitAborted(labels MetricLabels) {
	if m, ok := e.cfg.Metrics.(LabeledRuntimeMetrics); ok {
		safeRuntimeMetric(func() { m.IncPolicyWaitAborted(labels) })
	}
}

// observeKeyWait records how long a delivery waited for a concurrency key.
func (e *engine) observeKeyWait(labels MetricLabels, seconds float64) {
	if m, ok := e.cfg.Metrics.(LabeledRuntimeMetrics); ok {
		safeRuntimeMetric(func() { m.ObserveKeyWait(labels, seconds) })
	}
}

// observeStats emits topology stats, preferring LabeledRuntimeMetrics.
func (e *engine) observeStats(labels MetricLabels, stats transport.TopologyStats) {
	if m, ok := e.cfg.Metrics.(LabeledRuntimeMetrics); ok {
		safeRuntimeMetric(func() { m.ObserveStatsLabeled(labels, stats) })
		return
	}
	if m, ok := e.cfg.Metrics.(RuntimeMetrics); ok {
		safeRuntimeMetric(func() { m.ObserveStats(labels.legacyName(), stats) })
	}
}

// TraceInjector optionally injects the current producer span into carrier.
// It must write only propagation headers, never credentials or payload data.
type TraceInjector interface {
	Inject(context.Context, Headers)
}

// TraceRecorder optionally records fixed, sanitized span events. Values passed
// by the core contain no original handler errors, panic values or payloads.
type TraceRecorder interface {
	RecordEvent(ctx context.Context, name string, attributes map[string]string)
}

func cloneHeaders(headers Headers) Headers {
	if headers == nil {
		return nil
	}
	copy := make(Headers, len(headers))
	for k, v := range headers {
		copy[k] = v
	}
	return copy
}

func (e *engine) traceOutcome(ctx context.Context, name, outcome string) {
	if recorder, ok := e.cfg.Tracer.(TraceRecorder); ok {
		safeTraceRecord(recorder, ctx, name, map[string]string{"outcome": outcome})
	}
}

func (e *engine) traceSettlement(ctx context.Context, decision, outcome string) {
	if recorder, ok := e.cfg.Tracer.(TraceRecorder); ok {
		safeTraceRecord(recorder, ctx, "settlement", map[string]string{"decision": decision, "outcome": outcome})
	}
}

func metricsName(name, subscriber string) string {
	if subscriber != "" {
		return name + "_" + subscriber
	}
	return name
}

// Attach propagation metadata without mutating driver-owned delivery state.
// The original envelope remains the durable source of headers for DLQ storage.
type observedDelivery struct {
	transport.Delivery
	message transport.Message
	ctx     context.Context
}

type sessionDelivery struct {
	transport.Delivery
	fail func(error)
}

type sessionLeaseDelivery struct {
	*sessionDelivery
	lease transport.LeaseDelivery
}

func (d *sessionLeaseDelivery) HeartbeatInterval() time.Duration {
	return d.lease.HeartbeatInterval()
}

func withSessionFailure(delivery transport.Delivery, fail func(error)) transport.Delivery {
	wrapped := &sessionDelivery{Delivery: delivery, fail: fail}
	if lease, ok := delivery.(transport.LeaseDelivery); ok {
		return &sessionLeaseDelivery{sessionDelivery: wrapped, lease: lease}
	}
	return wrapped
}

func (d *sessionDelivery) failSession(err error) {
	if d.fail != nil {
		d.fail(err)
	}
}

type sessionCanceler interface {
	failSession(error)
}

func (d *observedDelivery) Message() transport.Message {
	msg := d.message
	msg.Headers = cloneHeaders(msg.Headers)
	return msg
}

func (d *observedDelivery) failSession(err error) {
	if canceler, ok := d.Delivery.(sessionCanceler); ok {
		canceler.failSession(err)
	}
}

// Unknown broker-wide age/lag must not be replaced with engine-local samples.
func (e *engine) observeQueueAge(labels MetricLabels, env *Envelope) {
	readyAt := env.CreatedAt
	if env.RunAt > readyAt {
		readyAt = env.RunAt
	}
	if readyAt > 0 {
		age := max(0, time.Since(time.UnixMilli(readyAt)).Seconds())
		if m, ok := e.cfg.Metrics.(LabeledRuntimeMetrics); ok {
			safeRuntimeMetric(func() { m.ObserveQueueAgeLabeled(labels, age) })
			return
		}
		if metrics, ok := e.cfg.Metrics.(RuntimeMetrics); ok {
			safeRuntimeMetric(func() { metrics.ObserveQueueAge(labels.legacyName(), age) })
		}
	}
}

func safeMetric(call func()) {
	guardCall(panicScopeMetrics, "metrics hook", nil, call)
}

func safeRuntimeMetric(call func()) {
	guardCall(panicScopeMetrics, "runtime metrics hook", nil, call)
}

func safeTraceStart(tracer Tracer, ctx context.Context, operation string, carrier Headers) (context.Context, func()) {
	if tracer == nil {
		return ctx, noopRelease
	}
	type result struct {
		ctx context.Context
		end func()
	}
	started, err := guardValue(panicScopeTracer, "trace start", nil, func() (result, error) {
		spanCtx, end := tracer.Start(ctx, operation, carrier)
		return result{ctx: spanCtx, end: end}, nil
	})
	if err != nil || started.ctx == nil {
		return ctx, noopRelease
	}
	if started.end == nil {
		started.end = noopRelease
	}
	return started.ctx, func() {
		guardCall(panicScopeTracer, "trace end", nil, started.end)
	}
}

func safeTraceInject(injector TraceInjector, ctx context.Context, carrier Headers) {
	guardCall(panicScopeTracer, "trace inject", nil, func() { injector.Inject(ctx, carrier) })
}

func safeTraceRecord(recorder TraceRecorder, ctx context.Context, name string, attributes map[string]string) {
	guardCall(panicScopeTracer, "trace record", nil, func() { recorder.RecordEvent(ctx, name, attributes) })
}

type safeLogger struct{ base Logger }

func wrapSafeLogger(logger Logger) Logger {
	if logger == nil {
		return noopLogger{}
	}
	if _, ok := logger.(safeLogger); ok {
		return logger
	}
	return safeLogger{base: logger}
}

func (l safeLogger) Debug(msg string, args ...any) {
	guardCall(panicScopeLogger, "logger debug", nil, func() { l.base.Debug(msg, args...) })
}
func (l safeLogger) Info(msg string, args ...any) {
	guardCall(panicScopeLogger, "logger info", nil, func() { l.base.Info(msg, args...) })
}
func (l safeLogger) Warn(msg string, args ...any) {
	guardCall(panicScopeLogger, "logger warn", nil, func() { l.base.Warn(msg, args...) })
}
func (l safeLogger) Error(msg string, args ...any) {
	guardCall(panicScopeLogger, "logger error", nil, func() { l.base.Error(msg, args...) })
}
func (l safeLogger) DebugAsync(msg string, args ...any) {
	guardCall(panicScopeLogger, "logger debug async", nil, func() { l.base.DebugAsync(msg, args...) })
}
func (l safeLogger) InfoAsync(msg string, args ...any) {
	guardCall(panicScopeLogger, "logger info async", nil, func() { l.base.InfoAsync(msg, args...) })
}
func (l safeLogger) WarnAsync(msg string, args ...any) {
	guardCall(panicScopeLogger, "logger warn async", nil, func() { l.base.WarnAsync(msg, args...) })
}
func (l safeLogger) ErrorAsync(msg string, args ...any) {
	guardCall(panicScopeLogger, "logger error async", nil, func() { l.base.ErrorAsync(msg, args...) })
}

// noop components
type noopLogger struct{}

func (noopLogger) Debug(string, ...any)      {}
func (noopLogger) Info(string, ...any)       {}
func (noopLogger) Warn(string, ...any)       {}
func (noopLogger) Error(string, ...any)      {}
func (noopLogger) DebugAsync(string, ...any) {}
func (noopLogger) InfoAsync(string, ...any)  {}
func (noopLogger) WarnAsync(string, ...any)  {}
func (noopLogger) ErrorAsync(string, ...any) {}

type noopMetrics struct{}

func (noopMetrics) IncEnqueue(string, string)       {}
func (noopMetrics) IncDequeue(string)               {}
func (noopMetrics) IncComplete(string, string)      {}
func (noopMetrics) ObserveDuration(string, float64) {}

type noopTracer struct{}

func (noopTracer) Start(ctx context.Context, _ string, _ Headers) (context.Context, func()) {
	return ctx, func() {}
}
