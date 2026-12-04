# gRPC

Reusable gRPC client/server wrappers with unary and streaming recovery, error
mapping, metadata-free request logging, optional OpenTelemetry, and health checks.

## Production server

Load certificates from deployment-managed files or a secret provider. Configure
`ServerConfig.Credentials` with `credentials.NewTLS` (or `NewServerTLSFromFile`).
For mTLS, configure `ClientAuth: tls.RequireAndVerifyClientCert` and `ClientCAs`.
A nil server credential retains plaintext support for explicitly secured proxy
networks; the wrapper does not create certificates or enforce network isolation.

```go
cfg := common_grpc.DefaultServerConfig() // bounded message, stream, header, handshake and keepalive limits
cfg.Credentials = serverCredentials
cfg.ShutdownTimeout = 20 * time.Second
cfg.MaxRecvMsgSize = 1 << 20 // tune limits to the real payload
srv := common_grpc.NewServer(cfg,
    grpc.ChainUnaryInterceptor(authUnary),
    grpc.ChainStreamInterceptor(authStream),
)
// Register protobuf services before serving (gRPC rejects registration after Serve).
// Health starts NOT_SERVING; initialize dependencies, then mark ready:
srv.SetReady(true) // the server ("") and every registered service become SERVING

ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
defer stop()
lis, err := net.Listen("tcp", ":50051")
if err != nil { return err }
return srv.ServeContext(ctx, lis)
```

The snippet belongs in a function returning `error`; `authUnary`, `authStream`,
and `serverCredentials` are application-provided. Authenticate and authorize both
RPC types, including health/reflection according to deployment policy. Authentication
is not enabled automatically. Use **Chain** interceptor options so wrapper recovery
and error mapping enclose your interceptors. Native `UnaryInterceptor` and
`StreamInterceptor` run outside the wrapper chain and own their recovery policy.
Other native options are appended after wrapper options and may override them.

## Lifecycle and graceful shutdown

The gRPC module owns protocol-specific draining; `foundation` owns application
startup/shutdown order and signals when coordinating several services. A separate
generic gRPC graceful coordinator is unnecessary.

| API | Listener | Signal handling |
| --- | --- | --- |
| `Serve()` | Binds `Address` or `:Port` | Owns SIGINT/SIGTERM for a standalone process |
| `ListenAndServe(ctx)` | Binds with the caller context | Caller owns signals |
| `ServeContext(ctx, listener)` | Takes ownership of an existing listener | Caller owns signals |
| `Shutdown(ctx)` | Drains the server | No signal handling |

`Shutdown(ctx)` marks health NOT_SERVING, starts one shared graceful drain and
requests native `Stop` if the caller deadline or configured `ShutdownTimeout`
(default 30s) expires. Concurrent/repeated calls share the drain and at most one
forced stop. The first forced-shutdown error is retained for later calls and for
the serving result. Native listener closure alone does not mean draining is done;
`ServeContext` waits for the wrapper's terminal shutdown result.

Native stopping runs asynchronously so a handler ignoring cancellation, or
`grpc.WaitForHandlers(true)`, cannot make the wrapper wait beyond its deadline.
Forced shutdown returns a context error; it does **not** guarantee every application
goroutine has exited or native `Stop` has already returned. Handlers and spawned
goroutines must honor cancellation; Go cannot forcibly terminate them. Long-lived
streams need an application-defined termination/cancellation policy, otherwise the
drain reaches its deadline. Use `Shutdown`, rather than the embedded native
`Stop`/`GracefulStop`, when health and terminal-result handling are required.

`Serve()` owns signal handling and bounded draining and registers no callback in a
global registry. To coordinate multiple services use `foundation`, or call
`Shutdown` from an explicit instance coordinator. Prefer context-based APIs in
embedded applications and tests, and install only one application signal owner.

For `foundation`, keep blocking serving in `Component.Run`. The adapter can bind
in Start, serve in Run and invoke the wrapper shutdown in Stop:

```go
// grpcadapter: github.com/thanhbvha/go-common/v2/foundation/adapter/grpc
// app: an initialized foundation.App; srv: the wrapper created above
err := app.Register(grpcadapter.ComponentWithShutdown(
    "grpc", ":50051", srv.Server, srv.Shutdown,
))
if err != nil { return err }
return app.Run(context.Background()) // foundation owns SIGINT/SIGTERM and LIFO stop
```

`grpcadapter.Component` still supports native `*grpc.Server` with its existing
shutdown policy. Use `ComponentWithShutdown` for wrapper health/error semantics.
Do not also call `srv.Serve()`/`ListenAndServe`/`ServeContext` when the adapter owns
serving. Configure `ShutdownTimeout` within the application's total shutdown
budget and register dependencies before the server so they stop after its drain.

### Readiness

`Server.SetReady(bool)` sets the server (`""`) and every registered service to
SERVING or NOT_SERVING; health and reflection are not listed. Register services first,
because it reads the registered set. Call `SetReady(false)` while a dependency is down
and `SetReady(true)` when it is back. For per-service readiness (for example a
service whose own database is down) call `Health.SetServingStatus(name, status)`.
After `Shutdown` begins the health server ignores all changes and stays NOT_SERVING, so
a late `SetReady(true)` cannot re-advertise a draining server. It does nothing when
`EnableHealth` is false.

Reflection is disabled unless `EnableReflection` is true. Telemetry needs an
application-configured OpenTelemetry provider/exporter. Zero-value `ServerConfig`
disables optional middleware; start from `DefaultServerConfig()` to enable logging, telemetry
and health. Panic recovery and error mapping are mandatory and cannot be disabled.

Servers built from `DefaultServerConfig()` enforce the limits above. A service that
sends or receives more than 4 MiB per message, or needs more than 128 concurrent
streams per connection, must raise the matching field.

Recovery is always installed and has no `ServerConfig` switch. `DefaultServerConfig`
is a function: call `DefaultServerConfig()`.

## Client

```go
conn, err := common_grpc.NewClient(common_grpc.ClientConfig{
    Target: "dns:///orders.example.com:443",
    EnableTelemetry: true,
    UnaryTimeout: 5 * time.Second,
    // A DNS name with several addresses (e.g. a Kubernetes headless Service) needs
    // round_robin; the native default, pick_first, would use one backend only.
    ServiceConfig: common_grpc.ServiceConfigRoundRobin,
    KeepaliveTime: 5 * time.Minute, KeepaliveTimeout: 20 * time.Second,
    MapErrors: true, // optional: see "Client error mapping"
})
if err != nil { return err }
defer conn.Close()
// Reuse conn and generated clients across requests.
```

Clients default to verified TLS with system CA roots and TLS >= 1.2; a plaintext
development or proxy connection must set `Insecure: true`.
Set `Credentials` for a private CA or mTLS. Conflicting `Insecure` and `Credentials`,
blank targets, and negative timeouts return configuration errors. Additional native
`grpc.DialOption` values support credentials, interceptors, call limits and resolver
configuration. They are trusted overrides, not a security sandbox.

`ServiceConfig` is a JSON default service config. It is validated by `NewClient`, so a
malformed document returns an error at startup. Use it for `round_robin` (see
`ServiceConfigRoundRobin`) and for retry policy; a retry policy must only name methods
that are safe to repeat. Client keepalive is off unless `KeepaliveTime` is set. The
server closes connections whose pings arrive more often than its enforcement `MinTime`
(native default 5 minutes), so keep `KeepaliveTime` at or above it, or raise the server
limit with `grpc.KeepaliveEnforcementPolicy`. gRPC raises values below 10s to 10s.
Round-robin only sees new pods when the resolver refreshes: DNS is re-resolved when a
connection drops, not on a timer, so servers that need quick rebalancing should set
`MaxConnectionIdle` or a connection age limit.

`NewClient` is lazy: success does not establish connectivity or validate the remote
certificate. RPCs surface network/handshake failures. `UnaryTimeout` caps unary RPCs
and preserves shorter caller deadlines; zero requires the caller to set deadlines.
Set a context deadline/cancel function for streaming calls. Retries and wait-for-ready
are application choices: only retry operations safe to repeat, with a bounded budget.

## Client error mapping

`ClientConfig.MapErrors` is the inverse of the server error handler. A non-OK status from
a unary call, or from stream creation, `SendMsg`, `RecvMsg` and `CloseSend`, becomes a
`*xerrors.CustomError`. Its `Code` is the server's `ErrorInfo.Reason` (the original
`xerrors` code) or, when the server sent none, the gRPC code name such as `NOT_FOUND`.
Its `HTTPStatus` comes from the gRPC code (`NotFound` is 404, `Unavailable` is 503,
`DeadlineExceeded` is 504, `Canceled` is 499) and its `Message` is the status message.

```go
err := client.GetUser(ctx, req)
if errors.Is(err, xerrors.New("USER_NOT_FOUND", "", 0)) { /* branch on the server's code */ }
status.Code(err) // still codes.NotFound: the original status is the Cause
```

It is off by default because callers then see a different error type. `io.EOF`, local
errors and errors that are already `CustomError` pass through unchanged. A client-side
timeout from `UnaryTimeout` is mapped too, and stays recognizable by `status.Code`. Only
the status code and message cross the wire, not `Fields` or the server stack. Treat the
message as server-chosen text; a 5xx from the server already arrives as the generic
"Internal server error".

## Error and log policy

Both unary and streaming RPCs preserve explicit client-error gRPC statuses/details
and map `xerrors` to gRPC codes. Context cancellation/deadline errors are mapped correctly.
HTTP 422 maps to InvalidArgument and 413 to ResourceExhausted. Any non-nil error
with a success HTTP status maps to Internal rather than silently succeeding.
Unknown errors and 5xx `xerrors` expose a generic message. Explicit server/transport
statuses (`Internal`, `Unknown`, `DataLoss`, `Unavailable`, `Unimplemented`,
`DeadlineExceeded`, and `Canceled`) are rebuilt with generic messages and no
details. Other explicit statuses and 4xx `xerrors.Message` values are public
contracts: keep sensitive data out of them.

4xx `xerrors` also carry `CustomError.Code` as `errdetails.ErrorInfo.Reason`, so clients
can branch on it; 5xx codes stay private. A gRPC status wrapped with `%w` is rebuilt from
the innermost status, so the wrapping text is not sent. Besides the codes above, 410 maps
to NotFound, 412 to FailedPrecondition, 415 to InvalidArgument, 499 to Canceled and 502 to
Unavailable.

Logs include method, latency and status, without payloads, metadata, raw errors or
panic values. Server faults (`Internal`, `Unknown`, `DataLoss`, `Unavailable`) log at
Error, other failures at Warn, and `grpc.health.v1.Health` probes at Debug and without
OpenTelemetry spans. If `Serve` fails on its own (for example an accept error),
`ServeContext` runs the bounded `Shutdown` before returning. Recovery logs the panic's
Go type (`panic_type`, for example `runtime.boundsError`) and a stack trace, never the
value, and returns Internal. Protect access to
stack traces and telemetry. Panics produce a recovery event rather than a normal
completion log.

## Resource tuning and verification

`ServerConfig` carries the resource limits: `MaxRecvMsgSize`, `MaxSendMsgSize`,
`MaxConcurrentStreams`, `MaxHeaderListSize`, `ConnectionTimeout`, `MaxConnectionIdle`,
`KeepaliveTime` and `KeepaliveTimeout`. A non-positive value keeps the native gRPC
default, which is unbounded for sends, streams and idle time, so a zero-value
`ServerConfig{}` has no limits. `DefaultServerConfig()` sets 4 MiB messages each way,
128 streams per connection, 16 KiB headers, a 10s handshake and a 5m/20s keepalive
(no `MaxConnectionIdle`, since idle clients are normal for pooled connections). Native
options passed to `NewServer` apply afterwards and override these fields, including
`grpc.KeepaliveEnforcementPolicy` for clients that ping faster than the server allows.
Choose limits for the real payload and workload. Concurrent-stream limits are per
connection, not a global rate limit. Add application admission/rate limits where
needed. Coordinate keepalive with clients/load balancers rather than aggressive
PING intervals. Benchmark throughput and p95/p99 latency under representative load
before selecting buffer/window sizes or disabling logging/tracing.

Runnable, output-checked examples live in `grpc/example_test.go` and
`grpc/interceptors/example_test.go` (see `go doc` or pkg.go.dev); `examples/grpc` is a full
server and client with TLS/mTLS, auth, streaming and foundation lifecycle.

```sh
go test ./grpc/... ./examples/grpc/...
go test -race -count=3 ./grpc/...
go vet ./grpc/... ./examples/grpc/...
```

Tests cover verified TLS, mTLS (missing and untrusted client certificates are
rejected), rejection of plaintext by a default client, serving by `Address`, real
OpenTelemetry spans (health probes excluded), configured resource limits, opt-in
reflection, application readiness, unary/stream panic and error behavior, message
limits, unary deadlines, concurrent/repeated shutdown, retained forced-shutdown
errors, and bounded return even when a handler ignores cancellation. See the
[server/client example](../examples/grpc/README.md) for runnable plaintext,
TLS/mTLS, streaming, auth, health and deadline scenarios. Its development
certificates and shared-token identity are not production security configuration.

References: [authentication](https://grpc.io/docs/guides/auth/),
[deadlines](https://grpc.io/docs/guides/deadlines/),
[graceful shutdown](https://grpc.io/docs/guides/server-graceful-stop/),
[keepalive](https://grpc.io/docs/guides/keepalive/).
