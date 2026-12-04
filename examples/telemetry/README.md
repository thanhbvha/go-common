# Telemetry Example

Runnable scenarios for the [`telemetry`](../../telemetry/README.md) module. Every
scenario except `collector` runs offline: spans and metrics go to in-memory
exporters, so no collector is needed.

```powershell
go run ./examples/telemetry                       # every offline scenario
go run ./examples/telemetry -run=tracing          # one scenario
go run ./examples/telemetry -run=collector -endpoint localhost:4317 -insecure
go test -race -count=1 ./examples/telemetry/
```

| `-run` | File | Shows |
| --- | --- | --- |
| `config` | `config.go` | `DefaultConfig`, every `Validate` rejection, a production-shaped config (TLS, `Headers`, lower sampling, slower export) |
| `lifecycle` | `config.go` | `New` leaves globals alone, `InstallGlobal` is explicit, `Shutdown` is idempotent, closed runtime refuses `InstallGlobal`, canceled startup |
| `tracing` | `tracing.go` | `StartServerSpan`, `StartSpan`, `StartClientSpan`, `SetAttributes`, `RecordError`; parent/child links and one shared trace |
| `sampling` | `tracing.go` | `SamplingRate=0` records no root span; the parent-based sampler still honors a sampled upstream |
| `metrics` | `metrics.go` | `MustCounter`, `MustUpDownCounter`, `MustHistogram` (seconds by default) and overriding its unit and buckets |
| `propagation` | `propagation.go` | `InjectHTTPHeaders` / `ExtractHTTPHeaders` across two services; baggage crosses only with `EnableBaggage` |
| `http` | `propagation.go` | `nethttpmw.Telemetry` server spans with route templates and 5xx status, linked to a client span |
| `collector` | `collector.go` | Real OTLP/gRPC export of traces and metrics; the only scenario that needs a collector |

`-run=all` (the default) runs every offline scenario and restores the process
OpenTelemetry globals after each one. `collector` runs only when named and needs
`-endpoint`; add `-insecure` for a plaintext local collector. Without a reachable
collector it still starts, then reports a bounded shutdown error because the
final flush could not be delivered.

Start a local collector for the `collector` scenario, for example Jaeger
(OTLP gRPC on 4317):

```powershell
docker run --rm -p 16686:16686 -p 4317:4317 jaegertracing/all-in-one:latest
```

Search for the printed trace ID at http://localhost:16686.

## Wiring in a real service

Register telemetry as a Foundation resource so it starts first and flushes last.
[`examples/production`](../production) is the reference composition:

```go
var tel *telemetry.Telemetry
app.Register(foundation.Resource("telemetry", func(ctx context.Context) (err error) {
	cfg := telemetry.DefaultConfig("orders")
	cfg.Endpoint = os.Getenv("OTLP_ENDPOINT")
	if tel, err = telemetry.New(ctx, cfg); err != nil {
		return err
	}
	return tel.InstallGlobal() // once, before serving
}, func(ctx context.Context) error { return tel.Shutdown(ctx) }))
```

Middleware order, outer to inner: request ID, access log, recovery, HTTP
telemetry, auth. Gin, Echo and Fiber expose the same `Telemetry(name)` as
`nethttpmw`.

## Best Practices

- Pass the `ctx` returned by `Start*Span` down every call. A lost context
  breaks the trace.
- Always `End` a span. Use `span.IsRecording()` before building costly
  attributes: with 10% sampling, 90% of root spans record nothing.
- Keep span names and metric attributes bounded: route templates and status
  codes, never raw URLs, user IDs or error text. Each new value is a new series.
- Error text from `RecordError` is exported. Keep secrets and personal data out
  of errors, attributes and baggage.
- Create instruments once at startup. The `Must*` helpers panic on an invalid
  instrument, so call them during bootstrap.
- Always `Shutdown` with a bounded context. Without it the final batch of spans
  and metrics is lost.
- Prefer injecting `tel.TracerProvider()` / `tel.MeterProvider()` into reusable
  components. The package-level helpers read the globals, so call
  `InstallGlobal` first.
