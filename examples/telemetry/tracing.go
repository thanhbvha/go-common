package main

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/thanhbvha/go-common/v2/telemetry"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"
)

// localTracer installs an in-memory SDK tracer provider as the global one so
// the span helpers can be observed without a collector. Applications use
// telemetry.New + InstallGlobal instead; see the lifecycle and collector scenarios.
func localTracer() *tracetest.InMemoryExporter {
	exp := tracetest.NewInMemoryExporter()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp)))
	return exp
}

func printSpans(w io.Writer, spans tracetest.SpanStubs) {
	names := map[trace.SpanID]string{}
	for _, s := range spans {
		names[s.SpanContext.SpanID()] = s.Name
	}
	for _, s := range spans {
		parent := "root"
		if s.Parent.IsValid() {
			parent = "remote parent"
			if name, ok := names[s.Parent.SpanID()]; ok {
				parent = "child of " + name
			}
		}
		fmt.Fprintf(w, "  %-28s kind=%-8s %s status=%s", s.Name, s.SpanKind, parent, s.Status.Code)
		if s.Status.Description != "" {
			fmt.Fprintf(w, "(%s)", s.Status.Description)
		}
		for _, a := range s.Attributes {
			fmt.Fprintf(w, " %s=%s", a.Key, a.Value.Emit())
		}
		fmt.Fprintln(w)
	}
}

// runTracing uses the span helpers: server, internal and client spans, span
// attributes and error recording. Pass the returned ctx down so children link
// to their parent; losing the context breaks the trace.
func runTracing(ctx context.Context, w io.Writer, _ options) error {
	exp := localTracer()

	ctx, root := telemetry.StartServerSpan(ctx, "POST /checkout") // inbound request
	telemetry.SetAttributes(root, attribute.String("order.id", "ORD-8888"))
	if root.IsRecording() { // skip building costly attributes for unsampled spans
		telemetry.SetAttributes(root, attribute.Int("cart.items", 3))
	}

	_, cart := telemetry.StartSpan(ctx, "load-cart") // internal work
	cart.End()

	_, charge := telemetry.StartClientSpan(ctx, "payment.charge") // outgoing call
	// RecordError marks the span failed and ignores nil. The message is exported,
	// so keep secrets and personal data out of error text.
	telemetry.RecordError(charge, errors.New("payment provider timeout"))
	charge.End()

	root.End() // always end every span; the exporter only sees ended spans

	spans := exp.GetSpans()
	printSpans(w, spans)
	shared := true
	for _, s := range spans {
		shared = shared && s.SpanContext.TraceID() == root.SpanContext().TraceID()
	}
	fmt.Fprintf(w, "all %d spans share one trace: %t\n", len(spans), shared)
	return nil
}

// runSampling builds real providers with SamplingRate 0: no root span is
// recorded, so nothing is exported and the collector is never contacted.
func runSampling(ctx context.Context, w io.Writer, _ options) (err error) {
	cfg := telemetry.DefaultConfig("orders")
	cfg.Endpoint, cfg.Insecure = "localhost:4317", true
	cfg.EnableMetrics = false
	cfg.SamplingRate = 0 // 0 disables root sampling, 1 samples everything, 0.1 samples 10%
	tel, err := telemetry.New(ctx, cfg)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, closeTelemetry(ctx, tel)) }()

	tracer := tel.TracerProvider().Tracer("orders")
	_, root := tracer.Start(ctx, "unsampled-root")
	fmt.Fprintf(w, "SamplingRate=0 root span recording: %t\n", root.IsRecording())
	root.End()

	// The module's sampler is ParentBased(TraceIDRatioBased(rate)): a request the
	// upstream already sampled is recorded whatever the local rate, so distributed
	// traces stay complete. Shown on an in-memory provider with the same sampler,
	// because a recorded span would be exported and need a reachable collector.
	exp := tracetest.NewInMemoryExporter()
	local := sdktrace.NewTracerProvider(
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(0))),
		sdktrace.WithSyncer(exp),
	).Tracer("orders")
	upstream := trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    trace.TraceID{1},
		SpanID:     trace.SpanID{1},
		TraceFlags: trace.FlagsSampled,
		Remote:     true,
	})
	_, child := local.Start(trace.ContextWithRemoteSpanContext(ctx, upstream), "continues-upstream")
	fmt.Fprintf(w, "rate 0 with a sampled upstream parent recording: %t\n", child.IsRecording())
	child.End()
	return nil
}
