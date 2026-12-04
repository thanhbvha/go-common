package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/thanhbvha/go-common/v2/health"
)

func TestRunCheckers(t *testing.T) {
	var out bytes.Buffer
	before, after, err := runCheckers(t.Context(), &out)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]health.Status{
		"custom": health.StatusOK, "http-ok": health.StatusOK, "sql": health.StatusOK, "redis": health.StatusOK,
		"http-503-expected": health.StatusOK, "http-redirect-302": health.StatusOK,
		"http-503-unexpected": health.StatusDown, "http-redirect": health.StatusDown,
		"sql-down": health.StatusDown, "slow": health.StatusDown,
	}
	for name, status := range want {
		if got := before.Checks[name].Status; got != status {
			t.Errorf("before: %s = %s, want %s", name, got, status)
		}
	}
	if before.Checks["http-redirect"].Error == "" || !strings.Contains(before.Checks["slow"].Error, "deadline") {
		t.Errorf("expected redirect and timeout errors: %+v", before.Checks)
	}
	if after.Checks["redis"].Status != health.StatusDown {
		t.Errorf("redis must be down after the server stops: %+v", after.Checks["redis"])
	}
	if !strings.Contains(out.String(), "after stopping Redis") {
		t.Errorf("output: %q", out.String())
	}
}

func TestRunProbes(t *testing.T) {
	var out bytes.Buffer
	report, err := runProbes(t.Context(), &out)
	if err != nil {
		t.Fatal(err)
	}
	if !report.AllOK || report.Executions != 1 || report.MaxInFlight != 1 {
		t.Errorf("overlapping probes must share one healthy execution: %+v", report)
	}
	if report.Stuck1 == "" || report.Stuck2 != health.ErrCheckBusy.Error() || !report.Recovered {
		t.Errorf("stuck callback behavior: %+v", report)
	}
}

func get(t *testing.T, h http.Handler, path string) (int, string) {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec.Code, rec.Body.String()
}

func TestDiagnosticsHideSecretsOnPublicEndpoint(t *testing.T) {
	public, admin := newDiagnostics()

	for _, path := range []string{"/health", "/ready", "/live", "/ping"} {
		code, body := get(t, public, path)
		want := http.StatusServiceUnavailable
		if path == "/live" || path == "/ping" {
			want = http.StatusOK
		}
		if code != want {
			t.Errorf("public %s = %d, want %d", path, code, want)
		}
		if strings.Contains(body, "secret") || strings.Contains(body, "redis-password") {
			t.Errorf("public %s leaked a secret: %s", path, body)
		}
	}

	code, body := get(t, admin, "/ready")
	if code != http.StatusServiceUnavailable || !strings.Contains(body, "connection refused") {
		t.Errorf("admin must show dependency errors: %d %s", code, body)
	}
	if strings.Contains(body, "redis-password") {
		t.Errorf("admin leaked a panic value: %s", body)
	}
	var decoded health.HealthResponse
	if err := json.Unmarshal([]byte(body), &decoded); err != nil || decoded.Checks["cache"].Error != health.ErrCheckPanic.Error() {
		t.Errorf("panic must be sanitized to ErrCheckPanic: %v %+v", err, decoded.Checks["cache"])
	}
}

func TestRequireLoopback(t *testing.T) {
	for addr, ok := range map[string]bool{
		"127.0.0.1:3001": true, "[::1]:3001": true, "localhost:3001": true,
		"0.0.0.0:3001": false, ":3001": false, "10.0.0.5:3001": false, "example.com:3001": false, "nope": false,
	} {
		if err := requireLoopback(addr); (err == nil) != ok {
			t.Errorf("requireLoopback(%q) = %v, want ok=%t", addr, err, ok)
		}
	}
}

func TestStacksServeSameProbes(t *testing.T) {
	want := map[string]int{"/health": 503, "/ready": 503, "/live": 200}
	for _, stack := range []string{"nethttp", "gin", "echo"} {
		handler, err := httpRouter(stack, newChecker())
		if err != nil {
			t.Fatal(err)
		}
		for path, code := range want {
			if got, _ := get(t, handler, path); got != code {
				t.Errorf("%s %s = %d, want %d", stack, path, got, code)
			}
		}
	}
	app := newFiberRouter(newChecker())
	for path, code := range want {
		resp, err := app.Test(httptest.NewRequest(http.MethodGet, path, nil))
		if err != nil {
			t.Fatal(err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != code {
			t.Errorf("fiber %s = %d, want %d", path, resp.StatusCode, code)
		}
	}
	if app.Config().ReadTimeout <= 0 {
		t.Error("foundation's Fiber adapter requires a positive ReadTimeout")
	}
	if _, err := httpRouter("nope", newChecker()); err == nil {
		t.Error("unknown stack must be rejected")
	}
	if _, err := stackComponent("nope", "127.0.0.1:0", newChecker()); err == nil {
		t.Error("unknown stack must be rejected by stackComponent")
	}
}
