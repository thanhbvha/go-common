# Rate limiting (v2)

Atomic Redis fixed-window request quotas, with adapters for net/http, Fiber,
Gin and Echo. A window expires `Window` after the first request for its key.
Traffic across a window boundary can reach twice the configured limit; choose
an algorithm at the application edge if a strict sliding-window bound is needed.

```go
limiter, err := ratelimit.NewRedisLimiter(redisClient, "orders:api")
if err != nil { return err }
cfg := ratelimit.MiddlewareConfig{
    Policy: ratelimit.Config{Limit: 100, Window: 1500*time.Millisecond},
    FailurePolicy: ratelimit.FailClosed,
    OnError: func(ctx context.Context, err error) { /* record an outage metric */ },
}
limit, err := nethttplimit.Middleware(limiter, cfg, nil)
if err != nil { return err }
handler := limit(mux)
```

`NewRedisLimiter` accepts `redis.UniversalClient` for standalone, Sentinel and
Cluster. The client remains owned by the application. Namespaces/prefixes must
be distinct for unrelated quota policies. `Config.Validate` requires a positive
limit and a positive window expressed in whole milliseconds; there is no
seconds truncation. The same validation runs when calling `Allow` directly.

HTTP middleware construction requires an explicit failure policy:

- `FailClosed`: backend failure or missing quota result returns HTTP 503.
- `FailOpen`: bypasses failed checks; use when application availability outweighs
  quota enforcement. `OnError` still observes the failure.

Quota exhaustion returns 429 and `Retry-After`, with `X-RateLimit-Limit`,
`X-RateLimit-Remaining` and `X-RateLimit-Reset`. Error observers must be fast and
concurrency-safe.

An empty key (for example an API-key header the client did not send) is **not** a
backend failure and never bypasses the limit, even under `FailOpen`. All such
requests share one `anonymous` bucket, so they are throttled together. Make your
key function return a real identity whenever one exists.

All four adapters expose `Middleware(limiter, MiddlewareConfig, KeyGenerator)`
and return `(handler, error)`; check errors during bootstrap. They share one
decision path, `MiddlewareConfig.Check`, which returns a `Decision` (proceed or
status/message, plus `SetHeaders`). A custom adapter can call it instead of
re-implementing failure policy and headers.

The default key is the client IP, normalized the same way in every adapter:
IPv4-mapped IPv6 becomes IPv4, zones are dropped, and IPv6 is bucketed by `/64`
(one customer network) so rotating addresses inside it cannot evade a limit. The
trade-off: clients that genuinely share a `/64` (some mobile networks) share a
quota; pass your own `KeyGenerator` if that matters. Changing to this key
changes existing counters, so quotas restart after deploying it. The net/http
resolver uses the direct peer address and ignores forwarding headers. Configure
trusted proxies before using the framework IP resolvers, or provide a key
function based on authenticated user/API key. Place identity quotas after auth.

**Echo (`labstack/echo/v4` v4.16.3 and later):** without `Echo#IPExtractor`,
`c.RealIP()` returns only the direct peer address and ignores `X-Forwarded-For`
and `X-Real-IP`, which is what `DefaultKeyGenerator` uses. Behind a reverse proxy
or load balancer every client then shares the proxy's address and one quota
bucket. Set an extractor that trusts only your own proxies, for example
`e.IPExtractor = echo.ExtractIPFromXFFHeader(echo.TrustIPRange(ipNet))`
(`ipNet` is a `*net.IPNet` from `net.ParseCIDR`), or pass a
key function based on an authenticated identity. Without a proxy, use
`echo.ExtractIPDirect()`. Never trust forwarding headers from arbitrary clients.
## Redis behavior

The Lua script runs through `redis.NewScript` (EVALSHA, uploading the source only
when Redis has no copy), so a `SCRIPT FLUSH` or failover is handled. If a quota
key somehow lost its expiry (for example a manual `SET`), the script
starts a fresh window for it instead of blocking that key forever.

## Rejecting floods without Redis

`NewRedisLimiter` takes options. `WithDenyCache(maxEntries)` is off by default:

```go
limiter, err := ratelimit.NewRedisLimiter(client, "orders:api", ratelimit.WithDenyCache(10_000))
```

In a fixed window an exhausted key stays denied until its window ends, so this
process remembers that and answers repeat requests from memory, with no Redis
round trip. The cache is bounded (when full, new keys are simply not cached and
are checked in Redis), and an entry applies only to the same limit and window.
Trade-off: the cache is per process. If you delete or reset a quota key in Redis
by hand, a process that cached the denial keeps rejecting until that window ends.

```sh
go test -race ./ratelimit/...
# Optional, needs a disposable Redis (never shared data): concurrency, SCRIPT FLUSH,
# TTL repair and deny-cache checks against a real server.
RATELIMIT_REDIS_ADDR=127.0.0.1:6379 go test -race -tags=integration -run TestRedisLimiter ./ratelimit/
```

See [runnable examples](../examples/ratelimit/README.md).
