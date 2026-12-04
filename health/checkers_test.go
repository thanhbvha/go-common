package health_test

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/thanhbvha/go-common/v2/health"
)

func TestHTTPCheckerStatus(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer srv.Close()

	if err := health.HTTPChecker(srv.URL, 503)(t.Context()); err != nil {
		t.Fatalf("expected status should be healthy: %v", err)
	}
	if err := health.HTTPChecker(srv.URL, 200)(t.Context()); err == nil {
		t.Fatal("unexpected status must be unhealthy")
	}
	if err := health.HTTPChecker("://bad", 200)(t.Context()); err == nil {
		t.Fatal("invalid URL must be unhealthy")
	}
}

func TestHTTPCheckerDoesNotFollowRedirects(t *testing.T) {
	var loginHits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/login" {
			loginHits.Add(1) // a followed redirect would land here with 200
			return
		}
		http.Redirect(w, r, "/login", http.StatusFound)
	}))
	defer srv.Close()

	if err := health.HTTPChecker(srv.URL, 200)(t.Context()); err == nil {
		t.Fatal("redirect to a 200 page must not count as healthy")
	}
	if err := health.HTTPChecker(srv.URL, http.StatusFound)(t.Context()); err != nil {
		t.Fatalf("3xx should be compared as returned: %v", err)
	}
	if loginHits.Load() != 0 {
		t.Fatal("redirect was followed")
	}
}

func TestHTTPCheckerReusesConnection(t *testing.T) {
	var conns atomic.Int32
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(strings.Repeat("x", 2048))) // body the checker does not need
	}))
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.Start()
	defer srv.Close()

	check := health.HTTPChecker(srv.URL, 200)
	for range 5 {
		if err := check(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if got := conns.Load(); got != 1 {
		t.Fatalf("expected one reused connection, got %d", got)
	}
}
