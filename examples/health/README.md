# Health Example

Four runnable demos cover the `health` module. None needs Docker, a database or a broker:
Redis is an embedded `miniredis`, and the HTTP target is a loopback fake service.

```powershell
go run ./examples/health -demo=stacks      # default: probes on net/http, Fiber, Gin or Echo
go run ./examples/health -demo=checkers    # every built-in checker, before/after a failure
go run ./examples/health -demo=diagnostics # public probes vs. a protected admin endpoint
go run ./examples/health -demo=probes      # overlapping probes and stuck callbacks
```

Server demos accept `-addr` (default `127.0.0.1:3000`) and `-stop-after=5s` to exit by
themselves; otherwise Ctrl+C stops them. Foundation owns the lifecycle, so shutdown is
graceful and the `foundation.lifecycle` readiness check is added automatically.

## `stacks` — same probes on every framework

```powershell
go run ./examples/health -demo=stacks -stack=nethttp   # or fiber, gin, echo
Invoke-WebRequest http://127.0.0.1:3000/live                       # 200
Invoke-WebRequest http://127.0.0.1:3000/ready  -SkipHttpErrorCheck # 503
Invoke-WebRequest http://127.0.0.1:3000/health -SkipHttpErrorCheck # 503
```

The example simulates a failed Redis readiness check, so `/ready` and `/health` return 503
while `/live` stays 200. Readiness covers dependencies; liveness covers only the local
process so an outside outage never causes a restart loop. Pass the checker to Foundation
with `foundation.WithHealthChecker`. Gin and Echo run through the net/http adapter.

## `checkers` — built-in checkers

Runs `HTTPChecker` (expected status, unexpected status, redirect), `sqlchecker.New`,
`redischecker.New`, `CustomChecker` and a slow check cut off by `WithTimeout`, then stops
Redis and probes again.

- `HTTPChecker` does **not** follow redirects: a 302 is compared as returned, so a login
  redirect cannot make a broken service look healthy. Expect `302` explicitly if you mean it.
- `sqlchecker.New` takes any `PingContext(ctx) error`, such as `*sql.DB` or GORM's `db.DB()`.
- Raw errors are printed here only because the output is local.

## `diagnostics` — what a probe may reveal

```powershell
go run ./examples/health -demo=diagnostics   # public :3000, admin 127.0.0.1:3001
Invoke-WebRequest http://127.0.0.1:3000/ready -SkipHttpErrorCheck  # no error text
Invoke-WebRequest http://127.0.0.1:3001/ready -SkipHttpErrorCheck  # error text included
```

Raw dependency errors are hidden by default because probes are often exposed to load
balancers. `WithErrorDetails(true)` belongs only on a protected endpoint; this demo refuses
a non-loopback `-admin-addr`. A panicking check is reported as `health: check panicked`
and its value is never exposed on either endpoint. `/ping` shows a custom adapter using
`HealthResponse.HTTPStatus()` so the 200/503 mapping matches the built-in handlers.

## `probes` — concurrency guarantees

```text
overlapping probes: 10 probes, all ok=true, callback executions=1, max in flight=1
stuck callback: first probe="context deadline exceeded", next probe="health: previous check still running", recovered after release=true
```

- Probes that overlap (kubelet plus a load balancer) share one execution of each callback,
  so a healthy but slow dependency is not reported down by a second probe.
- A callback that ignores its context is never started twice. Probes report `ErrCheckBusy`
  until it returns, then the check recovers. Go cannot kill a callback; honor the context.

```powershell
go test -race ./examples/health
```

## Best Practices

- Liveness covers only the local process; readiness covers dependencies. Using one endpoint for both makes an outside outage restart healthy pods.
- Raw dependency errors stay hidden. Enable `WithErrorDetails(true)` only on a protected endpoint.
- Callbacks must honor their context; a callback that ignores it reports `ErrCheckBusy` until it returns.
- `HTTPChecker` does not follow redirects, so expect `302` explicitly if you mean it.
- Pass the checker to Foundation with `foundation.WithHealthChecker`.
