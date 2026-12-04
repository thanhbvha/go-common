# HTTP client example

Run `go run ./examples/httpclient` to see a local flaky server recover through
bounded GET retries; the mock server answers 503 because only 502/503/504 are
retried. `RunCircuitBreakerExample` shows HTTP failures counted by the breaker,
followed by an `ErrCircuitOpen` error (check it with `errors.Is`) before another
network request.

The v2 constructor returns `(*Client, error)`. Check construction errors, reuse a
client per downstream service, and pass request contexts into `Execute`.
HTTP status codes remain responses with nil Go error; inspect them explicitly.
POST and streaming bodies are not automatically retried. Unsafe methods require
an idempotency guarantee plus `WithIdempotentRetry` and a replayable body.

See [module contracts](../../httpclient/README.md) for transport injection,
response limits, tracing and total operation deadlines.

## Best Practices

- Check the constructor error, reuse one client per downstream service and pass request contexts into `Execute`.
- A status code is a response with a nil Go error: inspect it explicitly.
- Only bounded GET retries are automatic; POST and streaming bodies are not retried. Unsafe methods need an idempotency guarantee, `WithIdempotentRetry` and a replayable body.
- Check `ErrCircuitOpen` with `errors.Is`.
- Keep base URLs trusted and configured; the client is not an SSRF guard.
