# Rate Limit Example

This example runs the same Redis fixed-window limit on standard `net/http`,
Fiber, Gin, and Echo.

## Prerequisite

Start Redis and optionally set its address:

```powershell
$env:REDIS_ADDR="localhost:6379"
go run ./examples/ratelimit -stack=nethttp
```

Valid stacks are `nethttp`, `fiber`, `gin`, and `echo`. Each exposes
`GET http://localhost:3000/api/data` with a limit of five requests per ten
seconds.

```powershell
1..6 | ForEach-Object { Invoke-WebRequest http://localhost:3000/api/data -SkipHttpErrorCheck | Select-Object StatusCode }
```

The sixth request returns HTTP 429 with Retry-After. This example explicitly
uses FailClosed: Redis outages return HTTP 503 and never bypass the quota.
Applications choosing FailOpen must select it during middleware construction
and observe backend failures through OnError.

IP-based limits can group users behind NAT, and IPv6 clients are grouped by their
`/64`. For authenticated APIs, use a custom key generator based on a verified user
or API-key context, not a caller-supplied identity header. A generator that returns
an empty key does not bypass the limit; those requests share one `anonymous` bucket.

## Best Practices

- Choose `FailClosed` for protected APIs. `FailOpen` must be selected at construction and observed through `OnError`.
- Key authenticated APIs by a verified user or API key, never a caller-supplied identity header.
- IP-based limits group users behind NAT and group IPv6 clients by `/64`.
