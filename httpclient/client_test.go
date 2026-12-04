package httpclient

import (
	"context"
	"crypto/tls"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/go-resty/resty/v2"
	"github.com/sony/gobreaker/v2"
)

func TestHttpClient_Success(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("OK"))
	}))
	defer ts.Close()

	cfg := DefaultConfig(ts.URL)
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}

	resp, err := client.Execute(context.Background(), func(req *resty.Request) (*resty.Response, error) {
		return req.Get("/")
	})

	if err != nil {
		t.Fatalf("Expected no error, got %v", err)
	}
	if resp.String() != "OK" {
		t.Errorf("Expected 'OK', got %s", resp.String())
	}
}

func TestHttpClient_CircuitBreaker_Open(t *testing.T) {
	// Create a server that always returns 500
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer ts.Close()

	cfg := DefaultConfig(ts.URL)
	cfg.Retry.Enabled = false // Disable retry to test CB directly
	cfg.CircuitBreaker.ReadyToTripMinRequests = 3
	cfg.CircuitBreaker.ReadyToTripFailRatio = 1.0

	client, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}

	// Send 3 requests, all will fail (500), which should trip the breaker (MinRequests=3)
	for i := 0; i < 3; i++ {
		_, err := client.Execute(context.Background(), func(req *resty.Request) (*resty.Response, error) {
			return req.Get("/")
		})
		if err != nil {
			t.Errorf("HTTP status must not change return-error semantics: %v", err)
		}
	}

	// The 4th request should be blocked by the Circuit Breaker
	_, err = client.Execute(context.Background(), func(req *resty.Request) (*resty.Response, error) {
		return req.Get("/")
	})

	if !errors.Is(err, ErrCircuitOpen) || !errors.Is(err, gobreaker.ErrOpenState) {
		t.Errorf("Expected ErrCircuitOpen wrapping gobreaker.ErrOpenState, got %v", err)
	}
}

func TestHttpClient_DoesNotRetryPermanentFailures(t *testing.T) {
	attempts := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer ts.Close()

	cfg := DefaultConfig(ts.URL)
	cfg.CircuitBreaker.Enabled = false
	cfg.Retry.WaitTime = time.Millisecond
	cfg.Retry.MaxWaitTime = time.Millisecond
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := client.Execute(context.Background(), func(req *resty.Request) (*resty.Response, error) { return req.Get("/") }); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 {
		t.Fatalf("500 retried: attempts=%d", attempts)
	}
}

func TestExecuteErrorOmitsQueryAndCredentials(t *testing.T) {
	for _, retries := range []int{0, 1} {
		// BaseURL rejects credentials, but a request may still use an absolute URL.
		cfg := DefaultConfig("")
		cfg.Retry.MaxRetries = retries
		cfg.Retry.WaitTime = time.Millisecond
		cfg.Retry.MaxWaitTime = time.Millisecond
		c, err := NewClient(cfg)
		if err != nil {
			t.Fatal(err)
		}
		_, err = c.Execute(context.Background(), func(r *resty.Request) (*resty.Response, error) {
			return r.SetQueryParam("access_token", "s3cr3t").Get("http://user:pa55@127.0.0.1:1/orders/42#frag")
		})
		var urlErr *url.Error
		var netErr net.Error
		if err == nil || !errors.As(err, &urlErr) || !errors.As(err, &netErr) {
			t.Fatalf("retries=%d: want a *url.Error, got %v", retries, err)
		}
		msg := err.Error()
		for _, secret := range []string{"s3cr3t", "access_token", "pa55", "user:", "frag"} {
			if strings.Contains(msg, secret) {
				t.Fatalf("retries=%d: error leaks %q: %s", retries, secret, msg)
			}
		}
		if !strings.Contains(msg, "/orders/42") {
			t.Fatalf("retries=%d: path should remain for diagnosis: %s", retries, msg)
		}
	}
}

func TestPermanentNetworkError(t *testing.T) {
	if !permanentNetworkError(&url.Error{Err: &net.DNSError{IsNotFound: true}}) {
		t.Fatal("unknown host must not retry")
	}
	if !permanentNetworkError(&url.Error{Err: &tls.CertificateVerificationError{}}) {
		t.Fatal("certificate failure must not retry")
	}
	if permanentNetworkError(&url.Error{Err: &net.DNSError{IsTimeout: true}}) {
		t.Fatal("DNS timeout is transient")
	}
}

func TestCircuitBreakerIntervalDefaultsAndPoolSettings(t *testing.T) {
	cfg := DefaultConfig("http://example.com")
	cfg.CircuitBreaker.Interval = 0
	client, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if client.cfg.CircuitBreaker.Interval != time.Minute || client.cfg.MaxIdleConnsPerHost != 32 {
		t.Fatalf("defaults not applied: %+v", client.cfg)
	}
	tr := client.restyClient.GetClient().Transport.(*observedTransport).base.(*http.Transport)
	if tr.MaxIdleConnsPerHost != 32 {
		t.Fatalf("MaxIdleConnsPerHost=%d", tr.MaxIdleConnsPerHost)
	}
	cfg.MaxIdleConnsPerHost = -1
	if _, err := NewClient(cfg); err == nil {
		t.Fatal("negative pool size accepted")
	}
}

func TestHttpClient_Retry(t *testing.T) {
	attempts := 0
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts++
		if attempts < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("Finally OK"))
	}))
	defer ts.Close()

	cfg := DefaultConfig(ts.URL)
	cfg.CircuitBreaker.Enabled = false // Disable CB to test Retry
	cfg.Retry.MaxRetries = 3
	cfg.Retry.WaitTime = 10 * time.Millisecond

	client, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}

	resp, err := client.Execute(context.Background(), func(req *resty.Request) (*resty.Response, error) {
		return req.Get("/")
	})

	if err != nil {
		t.Fatalf("Expected no error due to retry, got %v", err)
	}

	if attempts != 3 {
		t.Errorf("Expected 3 attempts, got %d", attempts)
	}
	if resp.String() != "Finally OK" {
		t.Errorf("Expected 'Finally OK', got %s", resp.String())
	}
}
