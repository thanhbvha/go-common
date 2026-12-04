//go:build integration

package httpclient

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/go-resty/resty/v2"
	"github.com/thanhbvha/go-common/v2/telemetry"
)

// Exports through the repository's own OTLP/gRPC providers. Set
// HTTPCLIENT_OTLP_ENDPOINT=host:port of a disposable collector (insecure gRPC).
// The collector's output is inspected by the caller; this test proves that
// construction, recording and a flushing Shutdown succeed against a real receiver.
func TestMetricsExportThroughOTLPCollector(t *testing.T) {
	endpoint := os.Getenv("HTTPCLIENT_OTLP_ENDPOINT")
	if endpoint == "" {
		if os.Getenv("EVENTBUS_INTEGRATION_REQUIRED") == "1" {
			t.Fatal("HTTPCLIENT_OTLP_ENDPOINT is required")
		}
		t.Skip("set HTTPCLIENT_OTLP_ENDPOINT=host:port")
	}
	ctx := context.Background()
	tel, err := telemetry.New(ctx, telemetry.Config{
		ServiceName: "httpclient-it", ServiceVersion: "test", Environment: "test",
		Endpoint: endpoint, Insecure: true,
		EnableMetrics: true, EnableTracing: true, SamplingRate: 1,
		ExportInterval: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}

	hits := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hits++; hits <= 2 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	cfg := DefaultConfig(srv.URL)
	cfg.MeterProvider, cfg.TracerProvider, cfg.Propagator = tel.MeterProvider(), tel.TracerProvider(), tel.Propagator()
	cfg.Retry.MaxRetries, cfg.Retry.WaitTime, cfg.Retry.MaxWaitTime = 3, time.Millisecond, time.Millisecond
	cfg.CircuitBreaker.Name = "it-breaker"
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := client.Execute(ctx, func(r *resty.Request) (*resty.Response, error) { return r.Get("/") })
	if err != nil || resp.StatusCode() != http.StatusOK {
		t.Fatalf("resp=%v err=%v", resp, err)
	}
	client.CloseIdleConnections()

	// Shutdown flushes the periodic reader; an unreachable/rejecting collector surfaces here.
	flush, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := tel.Shutdown(flush); err != nil {
		t.Fatalf("export failed: %v", err)
	}
	if hits != 3 {
		t.Fatalf("server hits=%d want 3 (2 retried 503 + 1 success)", hits)
	}
}

// Trips the breaker so transition and rejection counters are exported too.
func TestBreakerMetricsExportThroughOTLPCollector(t *testing.T) {
	endpoint := os.Getenv("HTTPCLIENT_OTLP_ENDPOINT")
	if endpoint == "" {
		if os.Getenv("EVENTBUS_INTEGRATION_REQUIRED") == "1" {
			t.Fatal("HTTPCLIENT_OTLP_ENDPOINT is required")
		}
		t.Skip("set HTTPCLIENT_OTLP_ENDPOINT=host:port")
	}
	ctx := context.Background()
	tel, err := telemetry.New(ctx, telemetry.Config{
		ServiceName: "httpclient-it-breaker", ServiceVersion: "test", Environment: "test",
		Endpoint: endpoint, Insecure: true, EnableMetrics: true, ExportInterval: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusInternalServerError) }))
	defer srv.Close()

	cfg := DefaultConfig(srv.URL)
	cfg.MeterProvider = tel.MeterProvider()
	cfg.Retry.Enabled = false
	cfg.CircuitBreaker.Name = "it-breaker"
	cfg.CircuitBreaker.ReadyToTripMinRequests, cfg.CircuitBreaker.ReadyToTripFailRatio = 2, 1
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	var rejected error
	for i := 0; i < 4; i++ {
		_, rejected = client.Execute(ctx, func(r *resty.Request) (*resty.Response, error) { return r.Get("/secret/path?token=abc") })
	}
	if !errors.Is(rejected, ErrCircuitOpen) {
		t.Fatalf("breaker did not open: %v", rejected)
	}
	flush, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := tel.Shutdown(flush); err != nil {
		t.Fatalf("export failed: %v", err)
	}
}
