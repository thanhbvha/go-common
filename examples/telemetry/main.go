package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/thanhbvha/go-common/v2/telemetry"
	"go.opentelemetry.io/otel"
)

// options carries the flags used by the collector scenario only.
type options struct {
	endpoint string
	insecure bool
}

// scenarios run in this order. Offline ones need no collector and are what
// -run=all executes; collector exports to a real OTLP/gRPC endpoint.
var scenarios = []struct {
	name    string
	offline bool
	run     func(context.Context, io.Writer, options) error
}{
	{"config", true, runConfig},
	{"lifecycle", true, runLifecycle},
	{"tracing", true, runTracing},
	{"sampling", true, runSampling},
	{"metrics", true, runMetrics},
	{"propagation", true, runPropagation},
	{"http", true, runHTTP},
	{"collector", false, runCollector},
}

func main() {
	var opt options
	name := flag.String("run", "all", "scenario to run: "+scenarioNames()+", or all (every offline scenario)")
	flag.StringVar(&opt.endpoint, "endpoint", "", "OTLP gRPC endpoint for -run=collector, for example localhost:4317")
	flag.BoolVar(&opt.insecure, "insecure", false, "plaintext OTLP for a trusted local collector")
	flag.Parse()
	if err := run(context.Background(), os.Stdout, *name, opt); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func scenarioNames() string {
	names := make([]string, len(scenarios))
	for i, s := range scenarios {
		names[i] = s.name
	}
	return strings.Join(names, ", ")
}

func run(ctx context.Context, w io.Writer, name string, opt options) error {
	for _, s := range scenarios {
		if name != s.name && (name != "all" || !s.offline) {
			continue
		}
		fmt.Fprintf(w, "\n--- %s ---\n", s.name)
		if err := isolated(func() error { return s.run(ctx, w, opt) }); err != nil {
			return fmt.Errorf("%s: %w", s.name, err)
		}
		if name != "all" {
			return nil
		}
	}
	if name == "all" {
		return nil
	}
	return fmt.Errorf("unknown scenario %q; use %s or all", name, scenarioNames())
}

// isolated restores the process-wide OpenTelemetry globals after a scenario.
// Each scenario installs the providers it needs before using them, so none
// depends on another. A global is only reset when it changed: OpenTelemetry
// logs an error when a global is set to its current value.
func isolated(fn func() error) error {
	tp, mp, pr := otel.GetTracerProvider(), otel.GetMeterProvider(), otel.GetTextMapPropagator()
	defer func() {
		if otel.GetTracerProvider() != tp {
			otel.SetTracerProvider(tp)
		}
		if otel.GetMeterProvider() != mp {
			otel.SetMeterProvider(mp)
		}
		if otel.GetTextMapPropagator() != pr {
			otel.SetTextMapPropagator(pr)
		}
	}()
	return fn()
}

// closeTelemetry flushes and stops the providers. The wait is bounded so an
// unreachable collector cannot hang shutdown; cleanup itself continues once.
func closeTelemetry(ctx context.Context, tel *telemetry.Telemetry) error {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := tel.Shutdown(ctx); err != nil {
		return fmt.Errorf("telemetry shutdown (flush may be incomplete): %w", err)
	}
	return nil
}
