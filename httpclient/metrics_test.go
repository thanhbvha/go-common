package httpclient

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/go-resty/resty/v2"
	"github.com/sony/gobreaker/v2"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func newTestMetrics(t *testing.T) (*sdkmetric.ManualReader, *sdkmetric.MeterProvider) {
	t.Helper()
	reader := sdkmetric.NewManualReader()
	return reader, sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader))
}

// collected returns the total of an int counter, or the sample count of a histogram.
func collected(t *testing.T, reader *sdkmetric.ManualReader, name string) int64 {
	t.Helper()
	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != name {
				continue
			}
			switch d := m.Data.(type) {
			case metricdata.Sum[int64]:
				for _, p := range d.DataPoints {
					total += p.Value
				}
			case metricdata.Histogram[float64]:
				for _, p := range d.DataPoints {
					total += int64(p.Count)
				}
			}
		}
	}
	return total
}

func respond(status int) transportFunc {
	return func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader("x")), Request: r}, nil
	}
}

func TestMetricsCountAttemptsAndRetries(t *testing.T) {
	reader, provider := newTestMetrics(t)
	cfg := DefaultConfig("http://example.test")
	cfg.CircuitBreaker.Enabled = false
	cfg.MeterProvider = provider
	cfg.Retry.MaxRetries, cfg.Retry.WaitTime, cfg.Retry.MaxWaitTime = 2, time.Millisecond, time.Millisecond
	cfg.Transport = respond(http.StatusServiceUnavailable)
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := client.Execute(context.Background(), func(r *resty.Request) (*resty.Response, error) { return r.Get("/") }); err != nil {
		t.Fatal(err)
	}

	// 1 first attempt + 2 retries. The hook also fires after the last attempt, which must not count.
	if got := collected(t, reader, "httpclient.attempt.duration"); got != 3 {
		t.Fatalf("attempts=%d want 3", got)
	}
	if got := collected(t, reader, "httpclient.retries"); got != 2 {
		t.Fatalf("retries=%d want 2", got)
	}
}

func TestMetricsRecordBreakerTransitionsAndRejections(t *testing.T) {
	reader, provider := newTestMetrics(t)
	cfg := DefaultConfig("http://example.test")
	cfg.Retry.Enabled = false
	cfg.MeterProvider = provider
	cfg.CircuitBreaker.ReadyToTripMinRequests, cfg.CircuitBreaker.ReadyToTripFailRatio = 2, 1
	userCalled := false
	cfg.CircuitBreaker.OnStateChange = func(string, gobreaker.State, gobreaker.State) { userCalled = true }
	cfg.Transport = respond(http.StatusServiceUnavailable)
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	do := func() error {
		_, err := client.Execute(context.Background(), func(r *resty.Request) (*resty.Response, error) { return r.Get("/") })
		return err
	}

	for i := 0; i < 2; i++ {
		if err := do(); err != nil {
			t.Fatal(err)
		}
	}
	if err := do(); !errors.Is(err, ErrCircuitOpen) {
		t.Fatalf("err=%v want ErrCircuitOpen", err)
	}

	if got := collected(t, reader, "httpclient.circuit_breaker.transitions"); got != 1 {
		t.Fatalf("transitions=%d want 1", got)
	}
	if got := collected(t, reader, "httpclient.circuit_breaker.rejected"); got != 1 {
		t.Fatalf("rejected=%d want 1", got)
	}
	if !userCalled {
		t.Fatal("user OnStateChange was dropped")
	}
}

func TestMetricsDisabledWithTelemetryOff(t *testing.T) {
	reader, provider := newTestMetrics(t)
	cfg := DefaultConfig("http://example.test")
	cfg.EnableTelemetry = false
	cfg.MeterProvider = provider
	cfg.Transport = respond(http.StatusOK)
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Execute(context.Background(), func(r *resty.Request) (*resty.Response, error) { return r.Get("/") }); err != nil {
		t.Fatal(err)
	}
	if got := collected(t, reader, "httpclient.attempt.duration"); got != 0 {
		t.Fatalf("recorded %d attempts with telemetry off", got)
	}
}

func TestMethodAttrBoundsCardinality(t *testing.T) {
	if got := methodAttr("GET").Value.AsString(); got != "GET" {
		t.Fatalf("GET -> %q", got)
	}
	if got := methodAttr("X-RANDOM-" + strings.Repeat("a", 50)).Value.AsString(); got != "_OTHER" {
		t.Fatalf("unknown method -> %q", got)
	}
}
