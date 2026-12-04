package main

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/thanhbvha/go-common/v2/telemetry"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// runMetrics uses the Must* helpers against an in-memory reader so the
// recorded values can be printed. In a service the global meter provider comes
// from telemetry.New(...).InstallGlobal().
func runMetrics(ctx context.Context, w io.Writer, _ options) error {
	reader := sdkmetric.NewManualReader()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))

	// Create instruments once at startup, not per request. The Must* helpers panic
	// on an invalid instrument, which is a programming error found at startup.
	requests := telemetry.MustCounter("orders.requests", "Handled order requests")
	inFlight := telemetry.MustUpDownCounter("orders.in_flight", "Requests being handled")
	// MustHistogram defaults to seconds with buckets from 1ms to 60s.
	latency := telemetry.MustHistogram("orders.duration", "Request latency in seconds")
	// Later options override the defaults, e.g. a millisecond histogram.
	queueWait := telemetry.MustHistogram("orders.queue_wait", "Queue wait in milliseconds",
		metric.WithUnit("ms"), metric.WithExplicitBucketBoundaries(1, 5, 25, 100, 500))

	for _, r := range []struct {
		took   time.Duration
		status string
	}{{12 * time.Millisecond, "200"}, {80 * time.Millisecond, "200"}, {2 * time.Second, "500"}} {
		inFlight.Add(ctx, 1)
		// Keep attribute values bounded: route templates and status codes, never
		// raw URLs, user IDs or error text, or every value becomes a new series.
		attrs := metric.WithAttributes(attribute.String("route", "/orders/{id}"), attribute.String("status", r.status))
		requests.Add(ctx, 1, attrs)
		latency.Record(ctx, r.took.Seconds(), attrs)
		inFlight.Add(ctx, -1)
	}
	queueWait.Record(ctx, 7)

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &rm); err != nil {
		return err
	}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, p := range d.DataPoints {
					fmt.Fprintf(w, "  %-18s unit=%-2s value=%d {%s}\n", m.Name, m.Unit, p.Value, p.Attributes.Encoded(attribute.DefaultEncoder()))
				}
			case metricdata.Histogram[float64]:
				for _, p := range d.DataPoints {
					fmt.Fprintf(w, "  %-18s unit=%-2s count=%d sum=%.3f {%s} bounds=%v\n", m.Name, m.Unit, p.Count, p.Sum, p.Attributes.Encoded(attribute.DefaultEncoder()), p.Bounds)
				}
			}
		}
	}
	return nil
}
