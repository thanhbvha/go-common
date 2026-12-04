# HTTP client (v2)

A checked Resty client with bounded retry, circuit breaking, response limits and
OpenTelemetry transport instrumentation. Clients reuse their connection pool.

```go
cfg := httpclient.DefaultConfig("https://orders.example.com")
cfg.Timeout = 5 * time.Second
client, err := httpclient.NewClient(cfg)
if err != nil { return err }
defer client.CloseIdleConnections()
resp, err := client.Execute(ctx, func(request *resty.Request) (*resty.Response, error) {
    return request.SetHeader("Accept", "application/json").Get("/orders")
})
if err != nil { return err }
// Inspect resp.StatusCode(): HTTP 4xx/5xx remain responses with nil error.
```

`Timeout` bounds the whole Execute operation, including retries, waits and body
reads; shorter caller deadlines win. Zero uses 10 seconds. Buffered responses
are capped by `MaxResponseBodyBytes` (default 4 MiB). Streaming RawBody consumers
must close the body; their request context remains live until EOF/Close/deadline.

Retries default to GET, HEAD and OPTIONS on transport errors or HTTP 502, 503
and 504. Other 5xx (500, 501, 505...) usually repeat, so they are returned as
responses without retry. Transport errors that a retry cannot fix are not retried
either: TLS certificate verification failures and unknown hosts (DNS "not found").
`MaxRetries` counts retries after the initial attempt. Waits use bounded Resty
backoff and honor context cancellation. Parsing/body-limit errors are not retried.
Reader, multipart and form bodies are not retried. Open raw streaming responses
are returned without retry so no discarded stream is leaked. Buffered byte/string/JSON
bodies can be replayed; applications must not mutate them during execution.

For an operation whose server explicitly supports idempotency, use
`httpclient.WithIdempotentRetry(ctx)` and a stable application idempotency key.
This opts unsafe methods into retry, while preserving the body replay guard.
Without this opt-in, POST/PATCH/PUT/DELETE are attempted once.

Circuit breakers observe the final logical operation, count transport failures
and 5xx, and exclude caller cancellation. When the breaker is not closed,
`Execute` returns `httpclient.ErrCircuitOpen` before sending a request. It wraps
the gobreaker cause, so `errors.Is` matches both `ErrCircuitOpen` and
`gobreaker.ErrOpenState` / `ErrTooManyRequests`; compare with `errors.Is`, not `==`.
Enabling it never changes HTTP status handling into a new application error contract.

One breaker guards the whole Client, so use one Client per destination. A Client
with an empty `BaseURL` that calls several hosts lets one failing host open the
breaker for all of them. `CBConfig.Interval` is the closed-state counting window;
zero (and `DefaultConfig`) uses 60 seconds. A breaker that never resets its
counts would let old successes hide a fresh outage. `OnStateChange` still runs
when metrics are enabled.

When `Transport` is nil the client clones the default transport and applies the
pool settings: `MaxIdleConnsPerHost` (zero uses 32, because net/http's default of 2
forces reconnects under concurrent load), `MaxConnsPerHost` (zero is unlimited)
and `ResponseHeaderTimeout`. The last one bounds each attempt's wait for response
headers (zero disables it), so one hung attempt cannot spend the whole `Timeout`
before a retry. These settings are ignored when you inject your own `Transport`.

Inject `Transport`, `TracerProvider`, `MeterProvider` and `Propagator` for custom
TLS/proxies, per-application telemetry and tests. Transport spans finish on network failure,
EOF, body close or request cancellation; parsed Resty error models are never
asserted as Go errors. Spans omit URL path/query and raw error text. Default Resty retry logging is
silent to prevent raw URL disclosure; applications own diagnostic logging and
can explicitly configure a trusted logger through Native. Errors returned by
`Execute` keep the scheme, host and path of the request URL but omit its
credentials, query string and fragment; `errors.As` still finds `*url.Error`.

## Metrics

With `EnableTelemetry`, the client records OpenTelemetry metrics on `MeterProvider`
(nil uses the global provider):

| Metric | Type | Meaning |
|---|---|---|
| `httpclient.attempt.duration` | histogram (s) | Time to response headers for one attempt; excludes body reads and retry waits |
| `httpclient.retries` | counter | Retries actually scheduled (not the last attempt) |
| `httpclient.circuit_breaker.transitions` | counter | Breaker state changes, by `circuit_breaker.state` |
| `httpclient.circuit_breaker.rejected` | counter | Requests rejected without being sent |

Attributes use a fixed vocabulary only: `http.request.method` (unknown methods
collapse to `_OTHER`), `http.response.status_code`, `error.type=transport`,
`circuit_breaker.name` and `circuit_breaker.state`. Like spans, metrics never carry
URLs, hosts, paths, query strings or raw error text. Set a distinct
`CircuitBreaker.Name` per client so breakers can be told apart.

`Native()` exposes trusted Resty configuration. Configure it before concurrent
use. Replacing transports/retry hooks/limits can bypass these guarantees.
When configured, BaseURL must be an HTTP(S) origin with an optional path prefix; credentials,
query strings (including an empty `?`), fragments, and opaque URLs are rejected.
For example, `https://example.com/api/v1/` plus `/orders` targets
`https://example.com/api/v1/orders`. Constructor validation also rejects malformed
URLs, negative timeouts/limits, invalid retry bounds and invalid breaker thresholds.

```sh
go test -race ./httpclient/...
# Optional: exports metrics through the repo's OTLP/gRPC providers to a disposable collector.
HTTPCLIENT_OTLP_ENDPOINT=127.0.0.1:4317 go test -tags=integration -run ExportThroughOTLPCollector ./httpclient/
```
