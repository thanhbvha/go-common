package main

import (
	"bytes"
	"strings"
	"testing"

	"go.opentelemetry.io/otel"
)

func TestOfflineScenarios(t *testing.T) {
	for name, want := range map[string][]string{
		"config": {
			"defaults validate: <nil>",
			"sampling rate must be between 0 and 1",
			"TLSConfig conflicts with Insecure",
			"exporter endpoint required",
			"exporters disabled, no endpoint: <nil>",
			"production-shaped config validate: <nil>",
		},
		"lifecycle": {
			"New left globals untouched: true",
			"InstallGlobal replaced the global tracer provider: true",
			"Shutdown twice: first=<nil> second=<nil>",
			"InstallGlobal after Shutdown: telemetry: runtime closed",
			"canceled=true",
		},
		"tracing": {
			"load-cart",
			"payment.charge",
			"child of POST /checkout",
			"status=Error(payment provider timeout)",
			"all 3 spans share one trace: true",
		},
		"sampling": {
			"SamplingRate=0 root span recording: false",
			"rate 0 with a sampled upstream parent recording: true",
		},
		"metrics": {
			"orders.in_flight",
			"bounds=[0.001 0.005 0.01",
			"unit=ms count=1 sum=7.000 {} bounds=[1 5 25 100 500]",
		},
		"propagation": {
			"baggage_enabled=false traceparent=true baggage_header=false same_trace=true remote_parent=true baggage_members=0",
			"baggage_enabled=true traceparent=true baggage_header=true same_trace=true remote_parent=true baggage_members=1",
		},
		"http": {
			"HTTP Request GET /orders/{id}",
			"http.route=GET /orders/{id}",
			"http.status_code=500",
			"child of call orders-api",
			"status=Error(Internal Server Error)",
		},
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			if err := run(t.Context(), &out, name, options{}); err != nil {
				t.Fatal(err)
			}
			for _, s := range want {
				if !strings.Contains(out.String(), s) {
					t.Errorf("output missing %q:\n%s", s, out.String())
				}
			}
		})
	}
}

func TestAllRunsOfflineScenariosAndRestoresGlobals(t *testing.T) {
	tp, mp, pr := otel.GetTracerProvider(), otel.GetMeterProvider(), otel.GetTextMapPropagator()
	var out bytes.Buffer
	if err := run(t.Context(), &out, "all", options{}); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "--- collector ---") {
		t.Fatal("all must not run the collector scenario")
	}
	if tp != otel.GetTracerProvider() || mp != otel.GetMeterProvider() || pr != otel.GetTextMapPropagator() {
		t.Fatal("scenarios leaked global OpenTelemetry state")
	}
}

func TestCollectorRequiresEndpointAndUnknownScenarioFails(t *testing.T) {
	var out bytes.Buffer
	if err := run(t.Context(), &out, "collector", options{}); err == nil || !strings.Contains(err.Error(), "-endpoint is required") {
		t.Fatalf("collector without endpoint: %v", err)
	}
	if err := run(t.Context(), &out, "nope", options{}); err == nil || !strings.Contains(err.Error(), "unknown scenario") {
		t.Fatalf("unknown scenario: %v", err)
	}
}
