package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"

	"github.com/thanhbvha/go-common/v2/telemetry"
	nethttpmw "github.com/thanhbvha/go-common/v2/web/middleware/nethttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/trace"
)

// offlineTelemetry builds providers with exporters disabled, so only the
// propagator is useful. It is installed globally for the helpers that read it.
func offlineTelemetry(ctx context.Context, baggageOn bool) (*telemetry.Telemetry, error) {
	cfg := telemetry.DefaultConfig("orders")
	cfg.EnableTracing, cfg.EnableMetrics = false, false
	cfg.EnableBaggage = baggageOn
	tel, err := telemetry.New(ctx, cfg)
	if err != nil {
		return nil, err
	}
	otel.SetTextMapPropagator(tel.Propagator())
	return tel, nil
}

// runPropagation moves a trace between two services through HTTP headers and
// shows that baggage crosses the boundary only when EnableBaggage is set.
func runPropagation(ctx context.Context, w io.Writer, _ options) error {
	localTracer()
	for _, baggageOn := range []bool{false, true} {
		tel, err := offlineTelemetry(ctx, baggageOn)
		if err != nil {
			return err
		}

		// Caller side: start a client span, then inject the context into headers.
		member, err := baggage.NewMember("tenant", "acme")
		if err != nil {
			return err
		}
		bag, err := baggage.New(member)
		if err != nil {
			return err
		}
		callerCtx, client := telemetry.StartClientSpan(baggage.ContextWithBaggage(ctx, bag), "call-orders")
		header := http.Header{}
		telemetry.InjectHTTPHeaders(callerCtx, header)

		// Callee side: a fresh context built only from the headers it received.
		extracted := telemetry.ExtractHTTPHeaders(context.Background(), header)
		remote := trace.SpanContextFromContext(extracted).IsRemote()
		serverCtx, server := telemetry.StartServerSpan(extracted, "handle-order")

		fmt.Fprintf(w, "baggage_enabled=%t traceparent=%t baggage_header=%t same_trace=%t remote_parent=%t baggage_members=%d\n",
			baggageOn, header.Get("traceparent") != "", header.Get("baggage") != "",
			server.SpanContext().TraceID() == client.SpanContext().TraceID(), remote, baggage.FromContext(serverCtx).Len())
		server.End()
		client.End()
		if err := closeTelemetry(ctx, tel); err != nil {
			return err
		}
	}
	// Baggage is arbitrary upstream data forwarded to every downstream call, so it
	// is off by default. Never put credentials or user payloads in it.
	return nil
}

// runHTTP wires the net/http middleware to a test server and calls it with an
// instrumented client. Gin, Echo and Fiber adapters expose the same Telemetry.
func runHTTP(ctx context.Context, w io.Writer, _ options) error {
	exp := localTracer()
	tel, err := offlineTelemetry(ctx, false)
	if err != nil {
		return err
	}
	defer closeTelemetry(ctx, tel)

	mux := http.NewServeMux()
	mux.HandleFunc("GET /orders/{id}", func(rw http.ResponseWriter, _ *http.Request) { rw.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /boom", func(rw http.ResponseWriter, _ *http.Request) {
		http.Error(rw, "internal error", http.StatusInternalServerError)
	})
	// Place Telemetry after request ID, access log and recovery, before auth.
	srv := httptest.NewServer(nethttpmw.Telemetry("HTTP Request")(mux))

	for _, path := range []string{"/orders/42", "/boom"} {
		// A fixed span name: a raw path in the name would create one series per ID.
		callCtx, span := telemetry.StartClientSpan(ctx, "call orders-api")
		req, err := http.NewRequestWithContext(callCtx, http.MethodGet, srv.URL+path, nil)
		if err != nil {
			span.End()
			srv.Close()
			return err
		}
		telemetry.InjectHTTPHeaders(callCtx, req.Header)
		resp, err := srv.Client().Do(req)
		if err != nil {
			telemetry.RecordError(span, err)
			span.End()
			srv.Close()
			return err
		}
		resp.Body.Close()
		span.End()
	}
	srv.Close() // waits for in-flight requests, so every server span has ended

	printSpans(w, exp.GetSpans())
	return nil
}
