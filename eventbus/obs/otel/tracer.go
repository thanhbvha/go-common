package otel

import (
	"context"
	"sort"

	"github.com/thanhbvha/go-common/v2/eventbus"
	otelapi "go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Tracer implements eventbus.Tracer, eventbus.TraceInjector and
// eventbus.TraceRecorder. It propagates context through the global
// TextMapPropagator, so install one (for example propagation.TraceContext)
// or spans will not link across processes.
type Tracer struct{ tracer trace.Tracer }

var (
	_ eventbus.Tracer        = (*Tracer)(nil)
	_ eventbus.TraceInjector = (*Tracer)(nil)
	_ eventbus.TraceRecorder = (*Tracer)(nil)
)

// NewTracer uses tp (the global TracerProvider when tp is nil).
func NewTracer(tp trace.TracerProvider) *Tracer {
	if tp == nil {
		tp = otelapi.GetTracerProvider()
	}
	return &Tracer{tracer: tp.Tracer(scope)}
}

// Start extracts remote context from carrier (the delivery headers) so a
// process span continues the publisher's trace. publish is a producer span,
// process a consumer span, settlement spans are internal.
func (t *Tracer) Start(ctx context.Context, operation string, carrier eventbus.Headers) (context.Context, func()) {
	if len(carrier) > 0 {
		ctx = otelapi.GetTextMapPropagator().Extract(ctx, propagation.MapCarrier(carrier))
	}
	kind := trace.SpanKindInternal
	switch operation {
	case "eventbus.publish":
		kind = trace.SpanKindProducer
	case "eventbus.process":
		kind = trace.SpanKindConsumer
	}
	ctx, span := t.tracer.Start(ctx, operation, trace.WithSpanKind(kind))
	return ctx, func() { span.End() }
}

func (*Tracer) Inject(ctx context.Context, carrier eventbus.Headers) {
	otelapi.GetTextMapPropagator().Inject(ctx, propagation.MapCarrier(carrier))
}

// RecordEvent adds a span event with the core's fixed, sanitized attributes,
// each prefixed "eventbus." and emitted in key order.
func (*Tracer) RecordEvent(ctx context.Context, name string, values map[string]string) {
	keys := make([]string, 0, len(values))
	for k := range values {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	attrs := make([]attribute.KeyValue, 0, len(keys))
	for _, k := range keys {
		attrs = append(attrs, attribute.String("eventbus."+k, values[k]))
	}
	trace.SpanFromContext(ctx).AddEvent(name, trace.WithAttributes(attrs...))
}
