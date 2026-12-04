package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/thanhbvha/go-common/v2/telemetry"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// runCollector is the real wiring: OTLP/gRPC export of traces and metrics to a
// collector (OpenTelemetry Collector, Jaeger, SigNoz, Grafana Tempo). Run it
// with -run=collector -endpoint localhost:4317 -insecure.
func runCollector(ctx context.Context, w io.Writer, opt options) (err error) {
	if opt.endpoint == "" {
		return errors.New("-endpoint is required, for example: -run=collector -endpoint localhost:4317 -insecure")
	}
	cfg := telemetry.DefaultConfig("demo-telemetry-service")
	cfg.ServiceVersion, cfg.Environment = "v1.0.0", "development"
	cfg.Endpoint = opt.endpoint
	cfg.Insecure = opt.insecure // false keeps verified TLS; set TLSConfig for a private CA
	cfg.SamplingRate = 1        // sample everything for the demo; use 0.01-0.1 under real traffic
	cfg.ExportInterval = 5 * time.Second

	tel, err := telemetry.New(ctx, cfg)
	if err != nil {
		return err
	}
	// Shutdown flushes batched spans and the last metrics. Without it the final
	// batch is lost on exit. The error shows an unreachable collector.
	defer func() { err = errors.Join(err, closeTelemetry(ctx, tel)) }()
	if err := tel.InstallGlobal(); err != nil {
		return err
	}
	fmt.Fprintln(w, "providers built; New does not prove the collector is reachable")

	counter := telemetry.MustCounter("api_requests_total", "Total API requests")
	latency := telemetry.MustHistogram("api_request_duration", "API latency in seconds")

	ctx, span := telemetry.StartSpan(ctx, "HandleCheckoutAPI")
	telemetry.SetAttributes(span, attribute.String("order.id", "ORD-8888"))
	start := time.Now()
	time.Sleep(150 * time.Millisecond) // simulated work
	attrs := metric.WithAttributes(attribute.String("route", "/api/checkout"), attribute.String("status", "200"))
	counter.Add(ctx, 1, attrs)
	latency.Record(ctx, time.Since(start).Seconds(), attrs)
	span.End()

	fmt.Fprintf(w, "recorded trace %s; search for it in your tracing UI\n", span.SpanContext().TraceID())
	return nil
}
