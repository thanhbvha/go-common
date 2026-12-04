package telemetry

import (
	"context"
	"slices"
	"testing"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestMustHistogramDefaultsToSecondBuckets(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	old := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	defer otel.SetMeterProvider(old)

	MustHistogram("default_latency", "d").Record(context.Background(), 0.012)
	MustHistogram("custom_latency", "d", metric.WithExplicitBucketBoundaries(1, 2)).Record(context.Background(), 0.012)

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	got := map[string]metricdata.Histogram[float64]{}
	for _, m := range rm.ScopeMetrics[0].Metrics {
		if h, ok := m.Data.(metricdata.Histogram[float64]); ok {
			if m.Unit != "s" {
				t.Fatalf("%s unit=%q", m.Name, m.Unit)
			}
			got[m.Name] = h
		}
	}
	if b := got["default_latency"].DataPoints[0].Bounds; !slices.Contains(b, .01) || !slices.Contains(b, 60.0) {
		t.Fatalf("default bounds=%v", b)
	}
	if b := got["custom_latency"].DataPoints[0].Bounds; !slices.Equal(b, []float64{1, 2}) {
		t.Fatalf("custom bounds=%v", b)
	}
}
