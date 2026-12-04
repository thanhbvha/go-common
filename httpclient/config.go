// Package httpclient provides a resilient HTTP client wrapper around go-resty.
// It features automatic Retries with exponential backoff, Circuit Breaker via gobreaker,
// and automatic OpenTelemetry W3C Trace Context propagation.
package httpclient

import (
	"net/http"
	"time"

	"github.com/sony/gobreaker/v2"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// Config represents the overall configuration for the HTTP Client.
type Config struct {
	BaseURL         string
	Timeout         time.Duration
	Retry           RetryConfig
	CircuitBreaker  CBConfig
	EnableTelemetry bool
	Transport       http.RoundTripper
	TracerProvider  trace.TracerProvider
	// MeterProvider receives attempt duration, retry and breaker metrics when
	// EnableTelemetry is set; nil uses the global provider.
	MeterProvider metric.MeterProvider
	Propagator    propagation.TextMapPropagator
	// MaxResponseBodyBytes caps buffered Resty responses; zero uses 4 MiB.
	MaxResponseBodyBytes int
	// Pool settings apply only when Transport is nil (the default cloned transport).
	// MaxIdleConnsPerHost: zero uses 32 (net/http's 2 forces reconnects under load).
	// MaxConnsPerHost: zero is unlimited.
	MaxIdleConnsPerHost int
	MaxConnsPerHost     int
	// ResponseHeaderTimeout bounds each attempt's wait for response headers, so a
	// hung attempt cannot consume the whole Timeout before a retry. Zero disables it.
	ResponseHeaderTimeout time.Duration
}

// RetryConfig configures the auto-retry mechanism.
type RetryConfig struct {
	Enabled     bool
	MaxRetries  int
	WaitTime    time.Duration
	MaxWaitTime time.Duration
}

// CBConfig configures the Circuit Breaker pattern.
//
// One breaker guards the whole Client, so use one Client per destination
// (a Client with an empty BaseURL that calls several hosts lets one failing
// host open the breaker for all of them).
type CBConfig struct {
	Enabled     bool
	Name        string
	MaxRequests uint32
	// Interval is the closed-state counting window; zero uses 60s so old successes
	// cannot mask a fresh outage.
	Interval               time.Duration
	Timeout                time.Duration
	ReadyToTripFailRatio   float64
	ReadyToTripMinRequests uint32
	OnStateChange          func(name string, from gobreaker.State, to gobreaker.State)
}

// DefaultConfig returns a recommended set of default configurations.
func DefaultConfig(baseURL string) Config {
	return Config{
		BaseURL:         baseURL,
		Timeout:         10 * time.Second,
		EnableTelemetry: true,
		Retry: RetryConfig{
			Enabled:     true,
			MaxRetries:  3,
			WaitTime:    1 * time.Second,
			MaxWaitTime: 5 * time.Second,
		},
		CircuitBreaker: CBConfig{
			Enabled:                true,
			Name:                   "default-cb",
			MaxRequests:            0,                // Defaults to one half-open probe
			Interval:               60 * time.Second, // Closed-state counts reset every Interval; 0 would never reset them
			Timeout:                30 * time.Second, // Time in open state before transitioning to half-open
			ReadyToTripMinRequests: 5,                // Minimum requests before checking failure ratio
			ReadyToTripFailRatio:   0.6,              // Trip if >= 60% failures
		},
	}
}
