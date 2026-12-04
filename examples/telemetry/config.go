package main

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"math"
	"time"

	"github.com/thanhbvha/go-common/v2/telemetry"
	"go.opentelemetry.io/otel"
)

// runConfig shows the defaults and every rule Config.Validate enforces before
// any exporter or connection is created.
func runConfig(_ context.Context, w io.Writer, _ options) error {
	cfg := telemetry.DefaultConfig("orders")
	fmt.Fprintf(w, "defaults: version=%s env=%s endpoint=%s tracing=%t metrics=%t sampling=%.1f insecure=%t interval=%s\n",
		cfg.ServiceVersion, cfg.Environment, cfg.Endpoint, cfg.EnableTracing, cfg.EnableMetrics, cfg.SamplingRate, cfg.Insecure, cfg.ExportInterval)
	fmt.Fprintf(w, "defaults validate: %v\n", cfg.Validate())

	fmt.Fprintln(w, "rejected configurations:")
	for _, c := range []struct {
		name   string
		mutate func(*telemetry.Config)
	}{
		{"empty service name", func(c *telemetry.Config) { c.ServiceName = " " }},
		{"sampling above 1", func(c *telemetry.Config) { c.SamplingRate = 1.5 }},
		{"sampling NaN", func(c *telemetry.Config) { c.SamplingRate = math.NaN() }},
		{"TLS with Insecure", func(c *telemetry.Config) {
			c.Insecure = true
			c.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS13}
		}},
		{"exporter without endpoint", func(c *telemetry.Config) { c.Endpoint = "" }},
		{"negative export interval", func(c *telemetry.Config) { c.ExportInterval = -time.Second }},
	} {
		cfg := telemetry.DefaultConfig("orders")
		c.mutate(&cfg)
		fmt.Fprintf(w, "  %-26s -> %v\n", c.name, cfg.Validate())
	}

	// Disabled exporters need no endpoint: the providers are no-ops.
	off := telemetry.DefaultConfig("orders")
	off.Endpoint, off.EnableTracing, off.EnableMetrics = "", false, false
	fmt.Fprintf(w, "exporters disabled, no endpoint: %v\n", off.Validate())

	// A production-shaped configuration: verified TLS (private CA or mTLS goes
	// in TLSConfig), collector auth in Headers, lower sampling, slower export.
	// Load real tokens from the environment or a secret store, never from code.
	prod := telemetry.DefaultConfig("orders")
	prod.ServiceVersion, prod.Environment = "v1.4.2", "production"
	prod.Endpoint = "collector.internal:4317"
	prod.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS13}
	prod.Headers = map[string]string{"x-scope-orgid": "tenant-a"}
	prod.SamplingRate = 0.05
	prod.ExportInterval = 30 * time.Second
	fmt.Fprintf(w, "production-shaped config validate: %v\n", prod.Validate())
	return nil
}

// runLifecycle walks the owned-provider lifecycle: New is local, installing
// globals is explicit, and Shutdown is idempotent and bounded.
func runLifecycle(ctx context.Context, w io.Writer, _ options) error {
	cfg := telemetry.DefaultConfig("orders")
	cfg.EnableTracing, cfg.EnableMetrics = false, false // no-op providers: no collector needed

	before := otel.GetTracerProvider()
	tel, err := telemetry.New(ctx, cfg)
	if err != nil {
		return err
	}
	fmt.Fprintf(w, "providers: tracer=%T meter=%T\n", tel.TracerProvider(), tel.MeterProvider())
	fmt.Fprintf(w, "New left globals untouched: %t\n", before == otel.GetTracerProvider())

	// Bootstrap owner only, before serving. Libraries should take the providers
	// as dependencies (tel.TracerProvider(), tel.MeterProvider()) instead.
	if err := tel.InstallGlobal(); err != nil {
		return err
	}
	fmt.Fprintf(w, "InstallGlobal replaced the global tracer provider: %t\n", before != otel.GetTracerProvider())

	first := closeTelemetry(ctx, tel)
	second := closeTelemetry(ctx, tel)
	fmt.Fprintf(w, "Shutdown twice: first=%v second=%v\n", first, second)
	fmt.Fprintf(w, "InstallGlobal after Shutdown: %v\n", tel.InstallGlobal())

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	_, err = telemetry.New(canceled, cfg)
	fmt.Fprintf(w, "New with a canceled context: canceled=%t\n", errors.Is(err, context.Canceled))
	return nil
}
