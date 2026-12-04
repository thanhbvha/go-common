# WebSocket examples

Runnable programs for the `websocket` module. All tokens, addresses and identities here are local demonstration values; do not reuse them outside local testing.

| Program | Needs a broker | Shows |
|---|---|---|
| [`v2`](v2/README.md) | Redis (NATS optional) | Complete v2 reference: trusted identities, Redis/NATS delivery, EventBus round trip, admin notifications, bounded shutdown |
| [`cluster`](cluster/README.md) | Redis + EventBus broker | Gateway, worker, router and publisher as separate processes; Kafka EventBus |
| `.` (this guide) | Redis (NATS optional) | The same server on net/http, Gin, Echo or Fiber, with a protocol-aware client |
| `client` | — | Interactive, scripted and single-message WebSocket client |
| `loadtest` | — | Concurrent load and scenario generator |
| `soak` | Docker | Linux/TLS soak harness (`soak/run.py`) |

For the current tenant-scoped Gateway/Router APIs start with [`v2`](v2/README.md). The rest of this guide covers the adapter example in this directory.

```text
examples/websocket/
├── main.go            server for net/http, Gin, Echo and Fiber
├── config.yaml        shared server/client/loadtest configuration
├── config.loadtest.yaml  limits raised for a local 1,000-socket load test
├── .env               the same configuration in flat dotenv form
├── client/            interactive and scripted client
├── loadtest/          load generator
├── v2/  cluster/  soak/
└── internal/exampleconfig/   shared typed config loader
```

## What the server demonstrates

`main.go` builds everything explicitly and never uses global manager discovery or `core.RegisterHandler`:

- `core.NewManagerWithConfig` with a manager-owned `core.EventRegistry`, a custom `core.Authorizer` and a manager-scoped `core.AtomicObserver`.
- Structured `core.Identity` authentication in every HTTP adapter.
- Per-user, per-account and per-tenant quotas; bounded queues, rate limits and handler supervision.
- Redis or NATS targeted delivery, with Redis as the session registry, and `ValidateProduction` before the manager is created.
- Protected `/admin/stats` and `/admin/shard` endpoints.
- HTTP shutdown, then WebSocket manager shutdown, each with a fresh 15-second deadline.

Requirements: Go as declared in `go.mod`, and a reachable Redis (add NATS for `-broker=nats`).

## Configuration

The server, client and load generator share one typed schema loaded by the repository `config` module. The default file is `examples/websocket/config.yaml`; select the dotenv form with `-config`:

```bash
go run ./examples/websocket -config=examples/websocket/.env
go run ./examples/websocket/client -config=examples/websocket/.env
go run ./examples/websocket/loadtest -config=examples/websocket/.env
```

Precedence, lowest to highest:

1. Built-in defaults.
2. The YAML or `.env` file selected by `-config` (or `WS_EXAMPLE_CONFIG`).
3. `WS_EXAMPLE_*` environment variables.
4. `WS_DEMO_TOKEN` and `WS_ADMIN_TOKEN` environment variables.
5. Command-line flags.

```bash
export WS_EXAMPLE_SERVER_ADDR=:18080
export WS_EXAMPLE_CLIENT_URL=ws://127.0.0.1:18080/ws
export WS_EXAMPLE_LOADTEST_TARGET=ws://127.0.0.1:18080/ws
export WS_EXAMPLE_CLIENT_TOKEN=replacement-token
```

PowerShell: `$env:WS_EXAMPLE_SERVER_ADDR=":18080"` and so on.

The checked-in file also holds `broker_key` (at least 32 bytes, identical on every node), which signs delivery messages between nodes.

## Quick start

The default configuration selects net/http, Redis delivery, scripted client mode, matching tokens and matching URLs.

```bash
go run ./examples/websocket           # terminal 1: server
go run ./examples/websocket/client    # terminal 2: scripted client
```

The scripted client probes health and stats, authenticates, then runs `session.info`, `system.ping`, `room.join`, `chat.send`, `user.notify`, `room.leave` and a normal close.

### Server flags

| Flag | Default | Purpose |
|---|---|---|
| `-config` | `examples/websocket/config.yaml` | YAML or `.env` file |
| `-stack` | `server_stack` | `nethttp`, `fiber`, `gin` or `echo` |
| `-broker` | `server_broker` | Targeted delivery: `redis` or `nats` (Redis always holds the registry) |
| `-addr` | `server_addr` | HTTP listen address |
| `-redis` | `server_redis` | Redis address (registry, and delivery for `-broker=redis`) |
| `-nats` | `server_nats` | NATS URL for `-broker=nats` |
| `-tenant` | `server_tenant` | Tenant used when a client omits `tenant_id` |

```bash
go run ./examples/websocket -stack=gin -broker=redis -addr=:8080
go run ./examples/websocket -stack=echo -broker=redis -redis=127.0.0.1:6379 -addr=:8080
go run ./examples/websocket -stack=fiber -broker=nats -nats=nats://127.0.0.1:4222 -addr=:8080
```

All four stacks expose the same routes and protocol, and the client does not change when you switch stacks. If the chosen broker is unreachable, startup fails; it never falls back to standalone mode.

### HTTP routes

| Route | Authentication | Purpose |
|---|---|---|
| `GET /ws` | Client bearer token | WebSocket upgrade |
| `GET /livez` | Public | Liveness: 200 while the process runs; never depends on brokers or draining |
| `GET /readyz`, `GET /health` | Public in this local example | Readiness: 503 while draining or when the executor/broker is unavailable (`/health` is an alias) |
| `GET /admin/stats` | Admin bearer token | Manager, executor, observer, limiter and broker statistics |
| `GET /admin/shard?shard=<id>` | Admin bearer token | One shard's connection count |

Point the orchestrator's liveness probe at `/livez` and the load balancer's readiness probe at `/readyz`. Using one endpoint for both is an outage amplifier: when Redis or NATS goes down, a combined probe fails on every node and the orchestrator restarts healthy processes, dropping every WebSocket, instead of just removing them from rotation. In production keep `/readyz`, stats and shard metadata on an internal listener.

```bash
curl http://127.0.0.1:8080/health
curl -H "Authorization: Bearer local-admin-token" http://127.0.0.1:8080/admin/stats
```

## Authentication and authorization

The client sends identity fields as query parameters and the token as a header:

```text
ws://127.0.0.1:8080/ws?user_id=alice&tenant_id=demo&account_id=member&session_id=alice-laptop
Authorization: Bearer <configured-client-token>
X-Request-ID: client-alice-laptop
```

The server turns these into a `core.Identity{UserID, TenantID, AccountID, SessionID, ExpiresAt}` that expires after 8 hours. Query-selected identity is acceptable only because this is a local demonstration with one shared token. A real service derives identity from validated JWT claims, a trusted session, mTLS metadata or authenticated middleware.

The example `demoAuthorizer` applies two rules: every event needs a non-empty `UserID` and `TenantID`, and a room ID must begin with `<TenantID>:` (so `demo:lobby` is allowed for tenant `demo`, and `another-tenant:lobby` is not). The authorizer runs before the handler; unauthorized events are dropped and counted by the observer, and room authorization errors are returned by the room handler as an `error` event.

## Events

Client messages are single text frames:

```json
{"type": "event.name", "data": {}}
```

Server messages add `request_id`:

```json
{"type": "event.name", "data": {}, "request_id": "client-session-id"}
```

| Request `type` | `data` | Response type | Behavior |
|---|---|---|---|
| `session.info` | `{}` | `session.info.result` | Identity, assigned shard, request ID and server time |
| `system.ping` | `{}` | `system.pong` | Application-level ping, separate from protocol ping/pong frames |
| `room.join` | `{"room_id":"demo:lobby"}` | `room.joined` | Authorizes and adds this connection; idempotent; reports connections in the room on this node |
| `room.leave` | `{"room_id":"demo:lobby"}` | `room.left` | Idempotent |
| `chat.send` | `{"room_id":"demo:lobby","text":"hello room"}` | `chat.message` to every room member on any node | Checks room access, then calls `routing.Router.SendToRoom` with the verified tenant; the sender receives its own message |
| `user.notify` | `{"user_id":"bob","text":"..."}` | `user.notification` to every session of that user in the sender's tenant | Calls `routing.Router.SendToUser`; the payload never selects the tenant |

Chat messages are not persisted. A production chat service should store the message first, then publish the live update.

**`error` events.** Business handlers report validation and room errors as:

```json
{"type":"error","data":{"source":"room.join","code":"FORBIDDEN","message":"You do not have permission to perform this operation"},"request_id":"client-alice-laptop"}
```

Only `source`, `code` and `message` are published. Known core authorization, payload, connection, timeout and room-limit failures map to fixed public messages. Application validation errors authored as `xerrors` with a 4xx status keep their public code and message, while their wrapped causes stay in server logs. Unknown errors and all 5xx failures become `INTERNAL_ERROR` with a generic message; raw `err.Error()`, error fields and stacks never reach clients. Events rejected by the authorizer before the handler runs are counted as dropped and produce no `error` event.

## Client

| Flag | Default | Purpose |
|---|---|---|
| `-config` | `examples/websocket/config.yaml` | Configuration file |
| `-url` | `client_url` | WebSocket endpoint |
| `-user`, `-tenant`, `-account`, `-session` | config (session generated if empty) | Identity fields |
| `-token` | `client_token` | Client bearer token |
| `-admin-token` | `admin_token` or the client token | Admin probe token |
| `-mode` | `client_mode` (`script` in the checked-in config) | `interactive`, `script` or `single` |
| `-room`, `-message`, `-target-user` | config | Default room, message, notification recipient |
| `-probe` | `client_probe` | Probe health and stats before connecting |

Interactive commands:

```text
/info    /ping    /join <room>    /leave <room>
/chat <room> <text>    /notify <user> <text>
/raw {"type":"system.ping","data":{}}    /help    /quit
```

A line without a slash is sent as `chat.send` to the default `-room`.

```bash
# scripted walkthrough (no stdin; good for smoke tests)
go run ./examples/websocket/client -mode=script -user=alice -tenant=demo -account=admin -target-user=bob
# one room message, then wait briefly for replies
go run ./examples/websocket/client -mode=single -user=alice -room=demo:lobby -message="one message"
```

### Two users in one room

Run the server, then in two terminals (each `-mode=interactive`):

```bash
go run ./examples/websocket/client -mode=interactive -user=bob   -room=demo:lobby   # then: /join demo:lobby
go run ./examples/websocket/client -mode=interactive -user=alice -room=demo:lobby   # then: /join demo:lobby, /chat demo:lobby hello bob
```

Both receive `chat.message`.

### One user on two devices

```bash
go run ./examples/websocket/client -mode=interactive -user=alice -session=alice-laptop
go run ./examples/websocket/client -mode=interactive -user=alice -session=alice-phone
```

From a third client, `/notify alice hello` reaches both sessions, within the per-user connection limit.

### Two nodes

Start any Redis, then two servers on different ports and stacks:

```bash
go run ./examples/websocket -stack=nethttp -broker=redis -redis=127.0.0.1:6379 -addr=:8080
go run ./examples/websocket -stack=gin     -broker=redis -redis=127.0.0.1:6379 -addr=:8081
```

Connect Bob to `:8081` and Alice to `:8080` (`-url=ws://127.0.0.1:8081/ws`), have both `/join demo:lobby`, and Alice's `/chat demo:lobby cross-node hello` reaches Bob. Use `-broker=nats -nats=nats://127.0.0.1:4222` for NATS Core; NATS here is best-effort and does not use JetStream.

## Limits used by the example

These are demonstration limits, not capacity claims.

| Setting | Value |
|---|---:|
| `MaxConnections` / `MaxShards` / `MaxShardConnections` | 20,000 / 64 / 1,000 |
| `SendQueueSize` / `InboundQueueSize` | 128 / 1,024 |
| `MaxMessageBytes` | 16 KiB |
| `MessagesPerSecond` / `MessageBurst` | 20 / 50 |
| `BytesPerSecond` / `ByteBurst` | 32 KiB / 64 KiB |
| `MaxPendingHandlers` / `MaxHandlerGoroutines` | 16 per connection / 64 per manager |
| `MaxRoomsPerConnection` | 50 |
| `SlowConsumerDropThreshold` | 2 consecutive full queues |
| `MaxConnectionsPerUser` / `Account` / `Tenant` | 5 / 100 / 5,000 per node |
| `WriteWait` / `PongWait` / `PingPeriod` | 5s / 60s / 50s |
| Upgrade rate limit | 100/s, burst 200, 20 connections per IP |

The queue, concurrency, connection and handshake limits are configurable through the YAML keys `executor_partitions`, `executor_queue_size`, `handler_concurrency`, `send_queue_size`, `inbound_queue_size`, `max_connections`, `max_connections_per_user`, `max_connections_per_account`, `max_connections_per_tenant`, `upgrade_rate`, `upgrade_burst` and `max_connections_per_ip`, or the matching `WS_EXAMPLE_` variables. Values must be positive. Raising a limit alone does not show higher capacity; tune against server queue and rejection metrics.

## Shutdown

On `SIGINT` or `SIGTERM` the server stops HTTP admission with a 15-second deadline, then calls `manager.Shutdown` with a fresh 15-second deadline, so a slow HTTP drain cannot exhaust the session cleanup budget. Manager shutdown closes pumps and shards, drains the owned executor, unregisters this manager's pub/sub handlers, shuts down the owned pub/sub manager and closes the Redis/NATS client; the logger is closed last. The same cleanup runs if the HTTP listener exits unexpectedly.

## Failure examples

- Wrong client token: `HTTP 401 unauthorized`.
- `/join private:lobby` as tenant `demo`: the room handler replies with `error source=room.join`.
- An event the authorizer refuses is dropped before the handler runs; the observer's `EventDropped` counter increases and no `error` event is sent.
- A message beyond the rate or size limits produces the protocol-level `error` envelope described in [CLIENT_PROTOCOL.md](../../websocket/CLIENT_PROTOCOL.md).

## Load generator

Scenarios: `message`, `idle`, `churn`, `fanout`, `reconnect`, `rolling-drain`.

```bash
go run ./examples/websocket/loadtest
go run ./examples/websocket/loadtest -connections=10 -messages=20 -scenario=message -rate=1
```

Flags: `-config`, `-target`, `-token`, `-tenant`, `-account`, `-accounts`, `-connections`, `-messages`, `-hold`, `-slow-readers`, `-event`, `-scenario`, `-reconnects`, `-churn-delay`, `-group-size`, `-rate`, `-output`. Defaults come from the `loadtest_*` keys, and each connection gets a unique structured identity. The default `system.ping` event always receives a response, so its latency metrics are meaningful. The load generator is for repeatable stress; the client is for functional checks and manual inspection.

**Small-group chat (`fanout`).** Start the server with `-config=examples/websocket/config.loadtest.yaml`, then:

```bash
go run ./examples/websocket/loadtest -config=examples/websocket/config.loadtest.yaml -scenario=fanout -output=fanout.json
```

Every client joins a unique test room, all joins complete, then each sends `chat.send` at the requested per-connection rate. `group-size` counts every recipient including the sender, and `connections` must be divisible by it: 1,000 connections, 60 messages and groups of 5 expect 300,000 receipts. Missing or duplicate receipts fail the run, and the final receipt wait is bounded to 10 seconds after each sender finishes. Messages are small correlation strings, so this does not simulate 1 KiB frames or persistence.

`config.loadtest.yaml` raises the handshake limits to 1,000/s, burst 4,000 and 2,000 per IP for a local generator with 1,000 sockets. Use it on both server and loadtest; credentials still come from environment variables. `-accounts=10` assigns clients to ten suffixed demo accounts without changing server quotas (100 per account, 5,000 per tenant).

Notes on the other scenarios and output:

- Every scenario keeps a socket reader running during idle/hold, so server ping/pong continues.
- `reconnect` reuses each client's session ID across cycles; `churn` creates a new one per cycle. `rolling-drain` is an idle probe while an operator drains the server: disconnects are reported as errors, and it neither starts a deployment nor reconnects.
- `successfulConnectionsCumulative` counts successful handshakes across cycles, `peakActiveConnections` the concurrent sockets, and `activeConnectionsAtEnd` should return to zero. `expectedReceipts`, `received`, `missingReceipts` and `duplicateReceipts` count application frames at clients. Fan-out percentiles measure send-to-client receipt, including intentional slow-reader delays, and use the first 100,000 receipts (`latencySamples`).
- `message` and `reconnect` use one outstanding request per client, and `system.ping` waits specifically for `system.pong`. A custom `-event` must be a request/reply event with no unrelated unsolicited replies. `-rate=0` removes pacing, and a slow request/reply cannot sustain the requested rate.
- `clientHeap*` and `clientGoroutines*` describe the load generator process, not the server; collect server `/admin/stats` separately and avoid running the generator on the server host when measuring capacity. Without TLS, real payload sizes, broker topology and a sustained soak, these runs do not establish production capacity.

## Moving to production

| Example choice | Production replacement |
|---|---|
| Shared static bearer token | JWT, secure session, mTLS or trusted identity middleware |
| Identity from query parameters | Claims from the authenticated context |
| In-memory chat event | Persist the message before fan-out |
| Public health route | Internal listener or infrastructure authorization |
| Static authorizer | Domain permission service or cached policy |
| Node-local quotas only | Distributed reservation when a strict cluster quota is needed |
| Redis Pub/Sub / NATS Core | Domain persistence plus outbox/inbox, or a durable queue, for messages that must not be lost |
| Configurable demo limits | Values established by Linux/TLS load and soak testing |

Shard-local user and room IDs must be globally unique; use the tenant-scoped router shown in [`cluster`](cluster/README.md) when IDs are unique only within a tenant. See the [module guide](../../websocket/README.md) for architecture, security and tuning.

## Build and test

```bash
go build ./examples/websocket ./examples/websocket/client ./examples/websocket/loadtest
go test ./websocket/... ./examples/websocket/...
go vet ./websocket/... ./examples/websocket/...
```

## Best Practices

- Derive `Identity` from verified server-side data. Query-selected identity in this example is a local demonstration only.
- Authorize publish and subscribe separately and scope rooms and routing by tenant.
- Keep a same-origin check or an explicit allowlist; never disable the origin policy.
- Use `/livez` for liveness and `/readyz` for readiness. One endpoint for both amplifies broker outages.
- Treat demo limits as examples, not capacity claims; persist chat messages before publishing live updates.
