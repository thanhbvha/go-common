package telemetry

import (
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

// Meter returns the global meter.
func Meter() metric.Meter {
	return otel.Meter("go-common/telemetry")
}

// MustCounter creates a new integer counter. It panics on error.
func MustCounter(name string, description string) metric.Int64Counter {
	counter, err := Meter().Int64Counter(name, metric.WithDescription(description))
	if err != nil {
		panic(err)
	}
	return counter
}

// MustHistogram creates a float64 latency histogram in seconds, with second-scale
// buckets (the SDK default buckets are millisecond-scale and would flatten
// latencies). Later opts override the defaults. It panics on error.
func MustHistogram(name string, description string, opts ...metric.Float64HistogramOption) metric.Float64Histogram {
	defaults := []metric.Float64HistogramOption{
		metric.WithDescription(description),
		metric.WithUnit("s"),
		metric.WithExplicitBucketBoundaries(.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60),
	}
	histogram, err := Meter().Float64Histogram(name, append(defaults, opts...)...)
	if err != nil {
		panic(err)
	}
	return histogram
}

// MustUpDownCounter creates a new up-down integer counter. It panics on error.
func MustUpDownCounter(name string, description string) metric.Int64UpDownCounter {
	counter, err := Meter().Int64UpDownCounter(name, metric.WithDescription(description))
	if err != nil {
		panic(err)
	}
	return counter
}
