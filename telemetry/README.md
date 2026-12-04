# Telemetry

`New` creates owned OpenTelemetry providers (OTLP/gRPC traces and metrics). It does
not modify process globals.

```go
cfg := telemetry.DefaultConfig("orders") // verified TLS, 10% root sampling
cfg.Endpoint = "collector.internal:4317"
runtime, err := telemetry.New(ctx, cfg)
if err != nil { return err }
// Prefer injection for reusable components:
tracer := runtime.TracerProvider().Tracer("orders")
_ = tracer
// A process bootstrap can explicitly install the successfully built providers:
if err := runtime.InstallGlobal(); err != nil { return err }
defer runtime.Shutdown(shutdownCtx)
```

Providers and propagator are available through `TracerProvider`, `MeterProvider` and
`Propagator`. Existing span/metric helpers use global OTel providers; call `InstallGlobal`
before serving when using those helpers. Applications own the single bootstrap install;
shutdown does not restore previous process globals.

## Configuration

| Field | Default | Notes |
| --- | --- | --- |
| `ServiceName` | required | Reported as `service.name`; blank is rejected |
| `ServiceVersion` | `v0.0.0` | `service.version` |
| `Environment` | `development` | `deployment.environment` |
| `Endpoint` | `localhost:4317` | OTLP gRPC `host:port`; required while tracing or metrics is enabled |
| `EnableTracing` / `EnableMetrics` | `true` / `true` | A disabled signal gets a no-op provider and needs no endpoint |
| `SamplingRate` | `0.1` | Must be in [0,1]; `0` records no root span, `1` records all; NaN is rejected |
| `Insecure` | `false` | Plaintext gRPC for a trusted local collector; conflicts with `TLSConfig` |
| `TLSConfig` | nil | Private CA or mTLS; cloned on `New` |
| `Headers` | nil | Collector authentication headers; copied on `New`. Load tokens from the environment or a secret store |
| `ExportInterval` | `15s` | Metric push period; `0` uses 15s, negative is rejected |
| `EnableBaggage` | `false` | Opt in to propagating upstream baggage |

`Validate` runs before any side effect, so an invalid configuration never creates an
exporter or a connection.

## Span helpers

These use the global tracer provider (call `InstallGlobal` first). With no SDK
installed they are no-ops.

| Function | Use |
| --- | --- |
| `StartSpan(ctx, name)` | Internal work |
| `StartServerSpan(ctx, name)` | Inbound request (`SpanKindServer`) |
| `StartClientSpan(ctx, name)` | Outgoing call (`SpanKindClient`) |
| `SetAttributes(span, kvs...)` | Add searchable attributes |
| `RecordError(span, err)` | Record the error and set status `Error`; nil is ignored |
| `InjectHTTPHeaders(ctx, header)` | Propagate the trace to a downstream service |
| `ExtractHTTPHeaders(ctx, header)` | Continue an upstream trace |

The caller must `End` every span and pass the returned context down so children link to
their parent. `RecordError` exports the error text: keep secrets and personal data out
of errors, attributes and baggage. Use `span.IsRecording()` before building costly
attributes, since unsampled spans discard them.

## Metric helpers

These use the global meter provider. Create instruments once at startup: the `Must*`
functions panic on an invalid instrument.

| Function | Instrument |
| --- | --- |
| `MustCounter(name, description)` | `Int64Counter` |
| `MustUpDownCounter(name, description)` | `Int64UpDownCounter` |
| `MustHistogram(name, description, opts...)` | `Float64Histogram` |

`MustHistogram` defaults to unit `s` and bucket boundaries from 1ms to 60s
(`.001, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60`). The SDK's own
default buckets are millisecond-scale and would flatten second-based latencies into
the first bucket. Pass `metric.WithUnit(...)` or `metric.WithExplicitBucketBoundaries(...)`
to override; later options win. Record seconds, for example `time.Since(start).Seconds()`.
Keep metric attributes bounded (route templates, status codes), never raw URLs, user IDs
or error text.

`Meter()` returns the global meter for custom instruments.

## Behavior

- A failed or canceled construction shuts down previously created providers in reverse
  order. Errors preserve causes with `errors.Join`.
- `SamplingRate` must be in [0,1]. Zero disables root sampling; parent sampling is honored
  (`ParentBased`), so a trace sampled upstream stays complete.
- TLS is the default. `Insecure=true` is an explicit choice for a trusted local collector;
  `DefaultConfig` keeps `Insecure=false`, so set it when the local collector is plaintext.
  `TLSConfig` supports private CAs/mTLS; `Headers` supports collector authentication.
- Baggage propagation is disabled unless `EnableBaggage=true`. Do not place credentials
  or user payloads in attributes or baggage.
- `Shutdown(ctx)` shares one cleanup operation and bounds each caller's wait; cleanup has
  an independent 30-second maximum, so a timed-out caller can call it again to collect
  the result. After `Shutdown`, `InstallGlobal` returns an error. Register it as a
  Foundation resource before servers.
- Exporter construction may connect lazily. A successful constructor does not prove the
  collector is reachable; choose outage monitoring appropriate to the deployment.

## HTTP and other integrations

The `web/middleware/{nethttp,gin,echo,fiber}` `Telemetry(name)` middleware creates one
server span per request, continues the upstream trace, and uses route templates, never
raw URLs. Place it after request ID, access log and recovery, before auth; see
[web](../web/README.md). Other modules (`db/orm`, `httpclient`, `grpc`, `graphql`,
`db/messaging/telemetry/otel`) take an application-owned provider or meter and export
through the same `New`/`InstallGlobal` bootstrap.

## Examples

[`examples/telemetry`](../examples/telemetry) has offline scenarios (configuration,
lifecycle, tracing, sampling, metrics, propagation, HTTP middleware) and a `collector`
scenario for real OTLP export. The [reference service](../examples/production) wires
`New`, `InstallGlobal` and `Shutdown` into Foundation.
