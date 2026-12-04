# WebSocket v2

WebSocket connections, bounded event execution and tenant-scoped realtime routing for `github.com/thanhbvha/go-common/v2`. Requires Go 1.26.11 or later. Import packages under `/v2/websocket`; there is no separate `websocket/v2` module.

Use explicit instances: `core.NewManagerWithConfig`, `core.NewEventRegistry`, a started `routing.Gateway` and a `routing.Router`. The core is framework independent; adapters cover net/http, Gin, Echo and Fiber. Global constructors and legacy pub/sub remain for existing applications.

Start with the [complete v2 example](../examples/websocket/v2/README.md).

## Choose an integration

| Requirement | Integration |
|---|---|
| One process with local connections | Manager + adapter; no broker |
| Target users, devices or rooms across nodes | Redis registry + Gateway + Router + Redis Pub/Sub or NATS Core delivery |
| Process business commands independently of connections | EventBus bridge, with Local or Business dispatch per event |
| Keep an existing shard-based publication path | Legacy `websocket/pubsub`; never also publish the same message through Router |
| Run the complete v2 flow | [v2 example](../examples/websocket/v2/README.md) |
| Split gateway / worker / router; mix Kafka, Redis, NATS | [cluster example](../examples/websocket/cluster/README.md) |
| Compare the four adapters, run a client or load generator | [adapter examples](../examples/websocket/README.md) |

```bash
go get github.com/thanhbvha/go-common/v2
```

## Architecture and ownership

```mermaid
flowchart LR
    Client --> Adapter[HTTP authentication and upgrade]
    Adapter --> Manager[core.Manager]
    Manager --> Shard[Local connection shard]
    Shard --> Connection[Bounded queue and socket writer]
    Connection --> Client
    Client --> Events[Validate and authorize events]
    Events --> Local[Local handler]
    Events --> Business[Business dispatch]
    Business --> Bus[EventBus command / worker / notification]
    Local --> Router[routing.Router]
    Bus --> Router
    Router --> Registry[Redis session and room leases]
    Router --> Delivery[Redis Pub/Sub or NATS Core RPC]
    Delivery --> Gateway[routing.Gateway]
    Gateway --> Connection
```

| Component | Responsibility | Ownership |
|---|---|---|
| `core.Manager` | Shards, connections, accounting, execution, supervision | Owns connections and an internally created executor; borrows Gateway |
| `core.Connection` | One reader, one writer, bounded outbound queue, identity, rooms | Shard owns cleanup of committed connections |
| `core.EventRegistry` | Validation, timeout, authorization and dispatch | Explicit instance per manager |
| `routing.Gateway` | Tenant/session/room indexes, leases, enqueue, dedupe | Start before Manager; close after Manager |
| `routing.Router` | Resolve locations, group destination nodes, inspect results | Uses a started transport; does not own broker clients |
| Redis registry | Session generations, TTLs, room membership | Borrows `redis.UniversalClient` |
| Delivery transport | Two node subscriptions, request/result correlation | Borrows the Redis/NATS connection; close before it |
| EventBus bridge | Declares `ws.command` / `ws.notification`, publishes and routes work | Borrows Bus and Router; declare before `Bus.Start` |

An injected event executor is borrowed. Legacy pub/sub is closed only with `PubSubOwnership: core.PubSubOwned`. Setting `ManagerConfig.Distributed` substitutes a noop legacy pub/sub manager, so use Router for cross-node traffic in that mode.

## Delivery contract

| Result | Meaning |
|---|---|
| `Enqueued` | The outbound queue accepted the payload, or the gateway remembers acceptance for this message and session generation |
| `Offline` | No resolved recipients; nothing is stored for later |
| `QueueFull` | The queue rejected this attempt; a failed enqueue is not deduped as delivered |
| `Stale`, `NotFound` | The location changed or disappeared; Router re-resolves at most twice |
| `Unavailable` | Lease, gateway state or capacity prevents acceptance |
| `Unknown` | No usable reply; publication may already have caused an enqueue |

Inspect **both** the error and `result.Retryable()`. Partial results can contain accepted and rejected recipients. Retry the same logical notification with the **same message ID and payload**, and never reuse an ID for an unrelated notification.

`Enqueued` is not a socket-write or client-receipt acknowledgement. Redis Pub/Sub and NATS Core provide no offline inbox, replay or exactly-once delivery: persist durable state and let clients resynchronize. EventBus retry and durability depend on its driver and do not make client delivery durable.

FIFO means the order of successful enqueue on each connection, not global ordering. Local events run through a partitioned executor. A timed-out handler that ignores its context may stay quarantined and overlap later work, so handlers must obey `ctx`.

## Minimal single-process server

Needs a server-issued credential in `WS_DEMO_TOKEN`. It binds that credential to a demo identity and exposes one `ping` event; replace the lookup with real authentication.

```go
package main

import (
    "context"
    "crypto/subtle"
    "errors"
    "log"
    "net/http"
    "os"
    "os/signal"
    "syscall"
    "time"

    wshttp "github.com/thanhbvha/go-common/v2/websocket/adapter/nethttp"
    "github.com/thanhbvha/go-common/v2/websocket/core"
    "github.com/thanhbvha/go-common/v2/websocket/limiter"
)

type pingPolicy struct{}

func (pingPolicy) CanSubscribe(context.Context, core.Identity, string) error {
    return core.ErrUnauthorized
}
func (pingPolicy) CanPublish(_ context.Context, i core.Identity, event string) error {
    if i.TenantID == "demo" && i.UserID == "alice" && event == "ping" { return nil }
    return core.ErrUnauthorized
}

func main() {
    token := os.Getenv("WS_DEMO_TOKEN")
    if len(token) < 32 { log.Fatal("set WS_DEMO_TOKEN to a credential of at least 32 bytes") }
    events := core.NewEventRegistry()
    events.Register("ping", core.HandlerConfig{
        Timeout: time.Second, MaxPayloadBytes: 128,
        Handler: func(_ context.Context, c *core.Connection, _ core.IncomingMessage) error {
            if !c.SendJSON(core.OutgoingMessage{Type: "pong", Data: "ok"}) { return core.ErrSendQueueFull }
            return nil
        },
    })
    cfg := core.DefaultManagerConfig()
    cfg.EventRegistry, cfg.Authorizer = events, pingPolicy{}
    cfg.Observer = &core.AtomicObserver{}
    cfg.MaxConnections, cfg.MaxConnectionsPerUser = 1000, 4
    if err := cfg.ValidateProduction(); err != nil { log.Fatal(err) }
    manager := core.NewManagerWithConfig(cfg)
    h := wshttp.NewHandler(wshttp.Config{
        Manager: manager,
        IPRateLimiter: limiter.NewKeyedRateLimiter(50, 100, 0, 0),
        ConnectionLimiter: limiter.NewConnectionLimiter(20),
        AuthenticateIdentity: func(r *http.Request) (core.Identity, error) {
            if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte("Bearer "+token)) != 1 {
                return core.Identity{}, core.ErrUnauthorized
            }
            return core.Identity{TenantID: "demo", UserID: "alice", ExpiresAt: time.Now().Add(time.Hour)}, nil
        },
    })
    mux := http.NewServeMux()
    mux.HandleFunc("GET /ws", h.HandleUpgrade)
    mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
        if !manager.Readiness().Ready { w.WriteHeader(http.StatusServiceUnavailable) }
    })
    server := &http.Server{Addr: "127.0.0.1:8090", Handler: mux, ReadHeaderTimeout: 5 * time.Second}
    failed := make(chan error, 1)
    go func() { failed <- server.ListenAndServe() }()
    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
    defer stop()
    select {
    case <-ctx.Done():
    case err := <-failed:
        if !errors.Is(err, http.ErrServerClosed) { log.Print("HTTP listener stopped") }
    }
    httpCtx, cancelHTTP := context.WithTimeout(context.Background(), 5*time.Second)
    if err := server.Shutdown(httpCtx); err != nil { log.Print("HTTP shutdown incomplete") }
    cancelHTTP()
    wsCtx, cancelWS := context.WithTimeout(context.Background(), 6*time.Second)
    defer cancelWS()
    if err := manager.Shutdown(wsCtx); err != nil { log.Print("WebSocket drain incomplete") }
}
```

Send `{"type":"ping","data":{}}` from an authenticated client. Input is `core.IncomingMessage{Type, Data}`; output is `core.OutgoingMessage{Type, Data, RequestID}`. `RequestID` comes from the server's request context; core defines no per-message client correlation or ACK.

## Adapters, identity and authorization

All adapters take a Manager, `AuthenticateIdentity` and upgrade/connection limiters. The default authentication rejects every upgrade, and `AuthenticateIdentity` overrides the legacy `Authenticate`.

| Adapter | Identity callback | Register upgrade |
|---|---|---|
| `adapter/nethttp` | `func(*http.Request) (core.Identity, error)` | `mux.HandleFunc("GET /ws", h.HandleUpgrade)` |
| `adapter/gin` | `func(*gin.Context) (core.Identity, error)` | `router.GET("/ws", h.HandleUpgrade)` |
| `adapter/echo` | `func(echo.Context) (core.Identity, error)` | `server.GET("/ws", h.HandleUpgrade)` |
| `adapter/fiber` | `func(*fiber.Ctx) (core.Identity, error)` | `app.Get("/ws", h.HandleUpgrade)` |

Net/http, Gin and Echo use the Gorilla Upgrader; Fiber exposes `CheckOrigin`. By default a request with an `Origin` must be same-origin, and a request without one is allowed. Cross-origin access needs an explicit allowlist, and Origin is not authentication. Trust proxy headers only behind configured trusted proxies.

The Echo adapter's default `ConnectionKey` is `c.RealIP()`. With `labstack/echo/v4` v4.16.3 or later and no `Echo#IPExtractor`, that is the direct peer address and forwarding headers are ignored, so behind a proxy all clients share one connection-limit bucket. Set `e.IPExtractor` (for example `echo.ExtractIPFromXFFHeader(echo.TrustIPRange(ipNet))`, trusting only your own proxies) or supply a `ConnectionKey` based on an authenticated identity.

A browser cannot set an arbitrary `Authorization` header on a WebSocket. Use verified same-site cookies or a separately designed short-lived upgrade ticket, and never put credentials in URLs.

Build `Identity` (`TenantID`, `UserID`, `AccountID`, `SessionID`, `ExpiresAt`) from verified server-side data. HTTP authentication, `CanPublish` and `CanSubscribe` are separate checks, and payload targets need validating and authorizing too. `ValidateProduction` requires an explicit non-nil authorizer but cannot verify your business policy.

Distributed identities need a tenant and a user. Without a `SessionID`, Manager creates one per physical connection. A stable authenticated `SessionID` identifies a device or login: registering it replaces the old location with a fresh generation, and the old owner is closed when renewal detects the fencing, not synchronously across the cluster.

Local `Shard.SendToUser` and `SendToRoom` are shard scoped and use raw identifiers, so they are not tenant security boundaries. Router always takes an explicit tenant. Client-supplied identity, role or tenant fields are neither authentication nor permission to pick privileged routing targets.

### Legacy shard rooms are single-node only

`Shard.SendToRoom`, `Shard.GetRoomSize` and `Shard.BroadcastRoomMessage` (and the Redis/NATS `pubsub` fan-out behind them) are deprecated and unsuitable for rooms that span users. Adapters place a connection on the shard `hash(userID)`, so two members of one room normally sit on different shards, and a shard only knows its own members:

- `Shard.SendToRoom` reaches only members on that shard.
- A room message from a peer node is routed by the *sender's* shard name, so it reaches only members on the identically named local shard.
- Room names are raw strings with no tenant namespace.

Use `routing.Router.SendToRoom(ctx, tenant, room, ...)` instead: it keys rooms by tenant and room, reaches every hosting node and reports per-node outcomes. `ValidateProduction` rejects a real `PubSub` without `Distributed`. `Shard.JoinRoom` remains the call that registers membership, because it also records the session in the registry that Router reads.

## Distributed setup and sends

The session registry requires Redis even with NATS delivery. NATS Core delivery does not need JetStream. Keep broker TLS verification on and load credentials from deployment configuration.

Startup wiring, given `ctx` and a connected Redis `UniversalClient`. Imports: `websocket/core`, `websocket/routing`, `websocket/routing/redis` as `redisrouting`, and optionally `websocket/routing/nats` as `natsrouting`.

```go
registry := redisrouting.NewRegistry(redisClient, "my-service")
delivery := redisrouting.NewTransport(redisClient, "my-service")
// Alternative: natsrouting.NewTransport(natsClient, "my-service")
gateway, err := routing.NewGateway(routing.GatewayConfig{
    Registry: registry, Transport: delivery, RegistryConcurrency: 32,
    LeaseTTL: 30*time.Second, RenewInterval: 10*time.Second,
    DedupeTTL: time.Minute, DedupeCapacity: 100000, MaxPayloadBytes: 16*1024,
})
if err != nil { return err }
if err := gateway.Start(ctx); err != nil { return err }
router, err := routing.NewRouter(routing.RouterConfig{
    Registry: registry, Transport: delivery, Timeout: 3*time.Second, MaxPayloadBytes: 16*1024,
})
if err != nil { return err }
cfg := core.DefaultManagerConfig()
cfg.Distributed, cfg.EventRegistry, cfg.Authorizer = gateway, applicationEvents, applicationPolicy
if err := cfg.ValidateProduction(); err != nil { return err }
manager := core.NewManagerWithConfig(cfg)
```

A router-only process starts delivery with `delivery.Start(startupCtx, routing.NewID(), nil)`. The node ID defaults to a UUID; a custom ID must be unique per process incarnation, including across rolling restarts.

```go
id := routing.NewID() // Persist and reuse this ID when retrying this logical send.
result, err := router.SendToUser(ctx, tenant, user, payload, id)
// Or: router.SendToSession(ctx, tenant, user, session, payload, id)
// Or: router.SendToRoom(ctx, tenant, room, payload, id)
if err != nil || result.Retryable() {
    // Keep partial outcomes; apply the application's bounded retry policy.
}
accepted := result.Count(routing.Enqueued)
```

A room fans out once per hosting node, across that node's shards. Room results carry compact node/status outcomes and recipient counts, so the outcomes length is not the audience size. Each send uses at most 32 destination workers, the transport allows 1,024 pending requests and caps encoded envelopes at 2 MiB. The default raw payload limit is 1 MiB; broker limits must also fit JSON/base64 and envelope overhead.

## Event handlers and EventBus

Register events on an explicit registry before constructing the Manager:

```go
events.Register("chat.send", core.HandlerConfig{
    Dispatch: core.Local, Timeout: 2*time.Second, MaxPayloadBytes: 2048,
    Validate: validateChatPayload,
    Handler: func(ctx context.Context, c *core.Connection, m core.IncomingMessage) error {
        return handleChat(ctx, c, m) // Authorize the payload's room/target here.
    },
})
events.Register("business.echo", core.HandlerConfig{
    Dispatch: core.Business, Timeout: 3*time.Second,
    MaxPayloadBytes: 2048, Validate: validateBusinessPayload,
})
```

`Local` is the default. `Business` publishes a validated command through `ManagerConfig.CommandPublisher`; once EventBus accepts the task, the connection no longer owns its lifetime. Malformed, unknown, unauthorized and rejected events are counted, but core does not send validation or handler error frames automatically: define that in your application protocol.

Before `Bus.Start`, create `websocket/integration/eventbus.New` with the borrowed Bus and Router, register a `ws.command` task handler and wire `CommandPublisher`. The bridge declares `ws.command` and `ws.notification`, and Router instances share the subscriber group `realtime-router`. Redis and NATS EventBus need the driver's `WithEventLayoutTargeted()` on the notification topology. [`examples/websocket/v2/app.go`](../examples/websocket/v2/app.go) shows the full wiring and worker.

Workers decode `BusinessCommand`, do idempotent work and publish a `Notification` with a stable ID. `Offline` is terminal success; unknown, queue-full or partial results can trigger EventBus retry and DLQ. The bridge does not own `Bus.Start`/`Drain`/`Close`. Database atomicity, outbox/inbox and business idempotency belong to the application. For Kafka EventBus and the publication dedupe policy, see the [cluster example](../examples/websocket/cluster/README.md).

## Configuration

Start from `core.DefaultManagerConfig()`. Most nonpositive limits normalize to defaults instead of disabling the feature.

| Core field | Default | Scope |
|---|---:|---|
| `MaxConnections` / `MaxShards` / `MaxShardConnections` | 200000 / 1000 / 100000 | Node-local admission; the shard count includes the default shard |
| `SendQueueSize` / `InboundQueueSize` | 256 / 4096 | Messages per connection / events per shard |
| `BroadcastQueueSize` | 4096 | Compatibility only; synchronous broadcast does not use it |
| `ExecutorPartitions` / `ExecutorQueueSize` | CPU count / 256 | Partitions and pending tasks per partition |
| `MaxHandlerGoroutines` / `MaxPendingHandlers` | CPU count × 4 / 64 | Supervised handlers per manager / pending work per connection |
| `MaxMessageBytes` | 1024 | Inbound frame bytes; independent of the Router outbound limit |
| `MessagesPerSecond` / `MessageBurst` | 100 / 200 | Per-connection message bucket |
| `BytesPerSecond` / `ByteBurst` | 65536 / 131072 | Per-connection inbound byte bucket |
| `MaxRoomsPerConnection` | 100 | Rooms per connection |
| `MaxViolations` | 20 | Consecutive bad messages before close 1008 |
| `SlowConsumerDropThreshold` | 3 | Consecutive queue drops before disconnect |
| `MaxConnectionsPerUser` / `Account` / `Tenant` | 0 | Optional node-local quotas; 0 means unlimited |
| `WriteWait` / `PongWait` / `PingPeriod` | 10s / 60s / 54s | Write deadline / pong-based read deadline / ping interval |
| `DrainTimeout` | 5s | Outbound drain budget shared across shards |
| `DisableLifecycleLogging` | false | Suppress lifecycle logs; set a privacy policy for other logs separately |

Admission counts active plus reserved connections. Quotas are node-local, not cluster-wide, and use raw `Identity` user/account/tenant values, so tenant-local IDs can share a quota unless identifiers are globally unique. The Redis registry defaults to 1,000 sessions per tenant/user; set `WithMaxSessionsPerUser` alongside your own quotas. Queues are bounded by item count, not bytes: size them for payloads, socket/TLS buffers, handlers and slow clients.

| Gateway / Router field | Default | Behavior |
|---|---:|---|
| Gateway `LeaseTTL` / `RenewInterval` | 30s / TTL ÷ 3 | Interval must be positive and below the TTL |
| Gateway `RegistryConcurrency` | 32 | Bound on simultaneous registry operations |
| Gateway `DedupeTTL` / `DedupeCapacity` | 1 minute / 100000 | Bounded and process-local; restart, expiry or eviction allow duplicates |
| Gateway `MaxPayloadBytes` | 1 MiB | Raw targeted payload bound |
| Router `Timeout` / `MaxPayloadBytes` | 5s / 1 MiB | Send deadline and raw payload bound |

## Coordination and room indexing

Lifecycle operations are ordered per logical session. Waits for a session gate or registry permit observe cancellation, and registry I/O never holds the shared index mutex. `Remove` detaches local state before broker work. Renewal processes idle sessions in batches of at most 256 and stays ordered with remove/leave; busy sessions are skipped, and a session whose lease expired rejects delivery.

Delivery snapshots recipients under the index lock, then enqueues under a separate per-session gate, so unrelated sessions progress while a single hot session still serializes. Dedupe uses up to 64 bounded stripes, so hash skew can evict entries before total capacity is reached.

Redis generations fence delayed cleanup. Lua keys share a tenant hash slot, so one hot tenant occupies one Redis Cluster slot. By default, room reads aggregate node IDs inside Redis but still scan legacy memberships on the server; new writers also maintain room-node leases.

`WithRoomNodeIndex` makes room reads proportional to hosting nodes. Enable it only after every writer supports the index and old memberships have expired or refreshed. Keep compatibility reads during a mixed-version rollout, and disable indexed reads before rolling writers back. The index adds writes and metadata; see [room lookup and node index rollout](routing/README.md#room-lookup-and-node-index-rollout).

Client-facing HTTP statuses, close codes, the `error` envelope and reconnect rules are in [CLIENT_PROTOCOL.md](CLIENT_PROTOCOL.md).

## Shutdown and drain

Manager lifecycle is `Starting → Running → Draining → Stopped`. Shutdown rejects new connections, detaches shard maps, stops outbound admission, flushes accepted messages in FIFO order, then closes sockets. The first caller's context and `DrainTimeout` bound the outbound drain across shards; expiry forces close, and later Shutdown calls do not erase retained drain failures. `ErrDrainIncomplete` means accepted messages could not all be written.

`Connection.Drain` flushes the outbound queue (it can also start pumps in the registration window before `Run`), but does not finish business work or acknowledge client receipt. `Close` is idempotent and does not wait for pumps. `Wait(ctx)` waits for lifecycle completion after `Run`; a canceled wait does not prove that a callback ignoring cancellation has stopped.

Order for borrowed dependencies:

1. Mark readiness false; stop HTTP upgrades and business publication from existing sockets.
2. Drain accepted business work and notification consumers while routing and sockets still work.
3. Call `Manager.Shutdown` with a fresh bounded context.
4. Close Gateway and any separate router transport, each with a fresh context.
5. Release broker clients after their borrowers stop, and report cleanup failures.

HTTP shutdown does not close hijacked WebSocket connections, and an already canceled signal context must not be reused for cleanup. `Gateway.Close` closes operation admission, cancels and joins in-flight work and renewal, compensates late registration commits, then closes the transport. If it times out, retry with a fresh budget before releasing clients. Closing the Gateway alone does not close sockets.

Unregister is best-effort with bounded retries and generation fencing, with lease expiry as the outage fallback. `DrainTimeout` bounds outbound work, not arbitrary user code or an executor/driver that ignores cancellation.

## Operations and verification

`Manager.Readiness` checks lifecycle, executor, broker and accounting; `/readyz` returns only the verdict. `GetStats` exposes connection, event, executor and supervisor counters, inbound/outbound outcomes and queue-latency buckets. Protect stats and management endpoints with admin authorization: adapters guard `HandleStats` and `HandleShardManagement` with `Config.AdminToken` (closed by default).

`websocket/metrics.Register` exports OpenTelemetry metrics. `AtomicObserver` implements `DrainObserver` and exposes `connectionsDrained`, `drainForced` and `drainDiscarded`. Gateway reports sessions, rooms, dedupe entries, lease failures, enqueues/rejections and unregister failures/retries; Router reports attempts, unknowns, partials and stale retries. Never use identity or payload labels, or credential-bearing log fields. Sizing, proxy settings, alerts and rollout order are in [PRODUCTION_RUNBOOK.md](PRODUCTION_RUNBOOK.md).

From the repository root:

```bash
go test ./websocket/... ./examples/websocket/...
go vet ./websocket/... ./examples/websocket/...
go test -race -count=10 ./websocket/core ./websocket/pool ./websocket/pubsub/... ./websocket/adapter/... ./websocket/routing/... ./examples/websocket/v2/...
```

Live pub/sub tests need Redis on `localhost:6379` and NATS on `localhost:4222` (the v2 example's Compose file deliberately uses other ports):

```bash
WS_REDIS_INTEGRATION=1 WS_NATS_INTEGRATION=1 go test -tags=integration -count=1 ./websocket/pubsub/redis ./websocket/pubsub/nats
```

Measurements and profiling steps are in [BENCHMARKS.md](BENCHMARKS.md); routing details are in [routing/README.md](routing/README.md). Synthetic fan-out numbers are not broker rankings or capacity claims: test with hot users, TLS, real payload sizes, node count, slow consumers and reconnect churn.
