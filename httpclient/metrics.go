package httpclient

import (
	"context"
	"net/http"
	"time"

	"github.com/sony/gobreaker/v2"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// metrics holds the client's instruments. A nil *metrics (telemetry disabled)
// is valid and records nothing. Attributes are fixed-vocabulary only: no URLs,
// paths, hosts or raw errors.
type metrics struct {
	attempts    metric.Float64Histogram
	retries     metric.Int64Counter
	transitions metric.Int64Counter
	rejected    metric.Int64Counter
}

func newMetrics(cfg Config) (*metrics, error) {
	if !cfg.EnableTelemetry {
		return nil, nil
	}
	provider := cfg.MeterProvider
	if provider == nil {
		provider = otel.GetMeterProvider()
	}
	meter := provider.Meter("go-common/httpclient")
	m := &metrics{}
	var err error
	if m.attempts, err = meter.Float64Histogram("httpclient.attempt.duration", metric.WithUnit("s"),
		metric.WithDescription("Time until response headers for one HTTP attempt; excludes body reads and retry waits")); err != nil {
		return nil, err
	}
	if m.retries, err = meter.Int64Counter("httpclient.retries", metric.WithDescription("Retries actually scheduled")); err != nil {
		return nil, err
	}
	if m.transitions, err = meter.Int64Counter("httpclient.circuit_breaker.transitions", metric.WithDescription("Circuit breaker state changes")); err != nil {
		return nil, err
	}
	if m.rejected, err = meter.Int64Counter("httpclient.circuit_breaker.rejected", metric.WithDescription("Requests rejected without being sent because the breaker was not closed")); err != nil {
		return nil, err
	}
	return m, nil
}

// methodAttr bounds cardinality: unknown methods collapse into one value.
func methodAttr(method string) attribute.KeyValue {
	switch method {
	case http.MethodGet, http.MethodHead, http.MethodPost, http.MethodPut, http.MethodPatch,
		http.MethodDelete, http.MethodOptions, http.MethodTrace, http.MethodConnect:
	default:
		method = "_OTHER"
	}
	return attribute.String("http.request.method", method)
}

// attempt records one transport round trip; status is 0 when it failed.
func (m *metrics) attempt(ctx context.Context, method string, status int, d time.Duration) {
	if m == nil {
		return
	}
	attrs := []attribute.KeyValue{methodAttr(method)}
	if status == 0 {
		attrs = append(attrs, attribute.String("error.type", "transport"))
	} else {
		attrs = append(attrs, attribute.Int("http.response.status_code", status))
	}
	m.attempts.Record(ctx, d.Seconds(), metric.WithAttributes(attrs...))
}

func (m *metrics) retry(ctx context.Context, method string) {
	if m != nil {
		m.retries.Add(ctx, 1, metric.WithAttributes(methodAttr(method)))
	}
}

func (m *metrics) transition(breaker string, to gobreaker.State) {
	if m != nil {
		m.transitions.Add(context.Background(), 1, metric.WithAttributes(
			attribute.String("circuit_breaker.name", breaker), attribute.String("circuit_breaker.state", to.String())))
	}
}

func (m *metrics) reject(ctx context.Context, breaker string) {
	if m != nil {
		m.rejected.Add(ctx, 1, metric.WithAttributes(attribute.String("circuit_breaker.name", breaker)))
	}
}
