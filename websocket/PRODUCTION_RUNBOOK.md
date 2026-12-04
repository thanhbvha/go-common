# WebSocket production runbook

Sizing, proxy settings, alerts and rollout for a cluster of WebSocket gateways. Reference scale: about 1,000 concurrent connections per node, load-tested to 5,000, with two application nodes and one Redis (with replica) or one NATS.

## 1. Topology and rules

- Cluster fan-out must use `routing.Gateway` + `routing.Router` (`ManagerConfig.Distributed`). The legacy `PubSub` path is single-node/dev only, and `ValidateProduction` rejects it otherwise.
- Build the manager with `core.NewProductionManager(cfg)`. It refuses a missing authorizer, a `PubSub` without `Distributed`, and a cluster transport that does not sign broker messages (`pubsub.AuthRequired`).
- Broker trust: a per-node ACL user plus TLS with verification on. HMAC signing is the second layer. `AllowUnauthenticatedBroker` is valid only when ACL + TLS/mTLS already make the broker the trust boundary.

## 2. Sizing

| Item | Guidance |
|---|---|
| File descriptors | One per connection plus broker/DB sockets. Set `ulimit -n` (or systemd `LimitNOFILE`) to at least 4× the connection target; 65536 for a 5k node. |
| Memory | About 17.5 KB heap and 4.4 goroutines per idle connection (10,000 connections behind a TLS proxy). Plan roughly 32 KB per connection once traffic and queues are included. |
| Goroutines | About 4 per connection. Alert on growth without a matching connection count. |
| Message limits | Chat: `MaxMessageBytes` 4096, `MessagesPerSecond` 10, `MessageBurst` 20. Defaults are 1 KB and 100/s; tune deliberately. |
| Handler capacity | `MaxHandlerGoroutines` defaults to `NumCPU*4`, shared by the node. Handlers must honour their `ctx`: one that ignores it keeps its permit and is counted as quarantined. |
| Redis legacy pubsub | One Redis connection per shard channel, up to `MaxShards`+1. Set `MaxShards` to 64–128 if you use it. |

## 3. Load balancer and proxy

- Allow WebSocket upgrade. The idle timeout must exceed `PongWait` (60 s default); use at least 120 s, or the proxy cuts healthy idle sockets and clients see 1006.
- Do **not** trust `X-Forwarded-For` for admission. The adapters key rate limits on the direct peer IP, so behind a proxy every client shares the proxy IP. Provide a verified `ConnectionKey` and size `IPRateLimiter` for it.
- Pass tokens in headers or a short-lived ticket, not the query string, which ends up in proxy logs.
- The origin policy belongs to `Upgrader.CheckOrigin`; the default is same-origin, and cross-origin must be explicit.
- Honour `Retry-After` on 429/503; clients follow [CLIENT_PROTOCOL.md](CLIENT_PROTOCOL.md).

## 4. Endpoints

| Path | Audience | Use |
|---|---|---|
| `/livez` | Orchestrator liveness | Always 200 while the process answers; never depends on brokers or draining |
| `/readyz` (`/health`) | Load balancer readiness | 200/503 only, no dependency detail; fails while draining or when the executor/broker is unavailable |
| `HandleStats`, `HandleShardManagement` | Operators | Require `Config.AdminToken` (`Authorization: Bearer`); an empty token always returns 401. Also put them on an internal listener |

Never point liveness at readiness: a broker outage would restart every healthy node and drop all sockets.

## 5. Metrics

`websocket/metrics.Register(meter, metrics.Sources{Manager, Gateway, Router})` exports OpenTelemetry instruments; the application owns the provider and exporter (OTLP or a Prometheus bridge). Collection reads `Manager.Snapshot()` on demand, with no sampling goroutine.

Suggested alerts:

| Signal | Condition |
|---|---|
| `websocket.ready` | 0 for more than 30 s on a node that is not draining |
| `websocket.slow_consumers` | Rate rising together with `websocket.drops{reason="outbound_queue"}` |
| `websocket.handlers.quarantined` | Any sustained increase: a handler ignores its context |
| `websocket.drops{reason="handler_capacity"}` | Non-zero: handler permits exhausted |
| `websocket.gateway.lease_failures` | Non-zero rate: registry slow or down; the node can drop to not-ready |
| `websocket.router.unknown` | Rising: deliveries with unknown outcome |
| `websocket.pubsub.subscription_errors` | Non-zero (legacy path) |
| `websocket.connections` | Close to `MaxConnections` or to the file-descriptor limit |
| `websocket.drain.forced` | Non-zero after a deploy: drain budget too short |

Labels are fixed enums. Never add user, tenant, room or IP labels, and never log credentials or payloads.

## 6. Rollout and drain

Stopping a node (same order as the README's "Shutdown and drain"):

1. Fail readiness (the Manager state leaves `Running`) so the load balancer stops sending new upgrades.
2. Drain business work while routing and sockets still work.
3. `Manager.Shutdown` with a fresh bounded context (`DrainTimeout`, 5 s default). Clients receive close 1001 and should reconnect with jitter.
4. Close `Gateway` and any separate router transport, each with a fresh context.
5. Release broker clients.

Rolling deploy: one node at a time; wait until the node reports `websocket.ready=1` and its connection count recovers before the next. All clients of a stopped node should reconnect within 60 s without overloading the survivor, so keep the `IPRateLimiter` burst large enough for that.

The Fiber `Server.Start` returns only after the port is bound, so a supervisor can treat a nil return as "listening". With `foundation.App`, prefer `foundation/adapter/fiber.Component` (bind in `Start`, serve in `Run`, graceful stop in `Stop`) and register the WebSocket manager shutdown as a separate component that stops *before* the listener.

## 7. Delivery matrix

| Traffic | Guarantee |
|---|---|
| Chat, lobby, presence via Router/Gateway | Best-effort: lost on a broker gap or reconnect |
| Legacy PubSub broadcast | Best-effort, single-node/dev only |
| Results, payments, mandatory notices | Use EventBus (durable) through the `integration/eventbus` bridge |

## 8. Troubleshooting

| Symptom | Likely cause | Check |
|---|---|---|
| Clients see 1006 | Proxy idle timeout below `PongWait`, client not reading the close frame, network death | Proxy timeouts; compare with the close codes in CLIENT_PROTOCOL.md |
| Clients see 1013 repeatedly | Slow consumer (`SlowConsumerDropThreshold` 3) or capacity | `slow_consumers`, `drops`, `MaxShardConnections` |
| 1008 after bursts | `MaxViolations` (20) consecutive rate-limit/malformed frames | Client sending faster than `MessagesPerSecond` |
| 503 on upgrade | Draining, node at `MaxConnections`, or a per-user/account/tenant quota | `/readyz`, `Retry-After` |
| `/readyz` flaps | Registry slow, so the Gateway lease is not renewed (renew budget is `LeaseTTL - RenewInterval`) | `gateway.lease_failures`, Redis latency |
| Every event gets `ErrHandlerCapacity` | Blocked handlers hold permits | `handlers.quarantined`, handler timeouts |
| Stats endpoint 401 | `AdminToken` not set (closed by default) | Adapter `Config` |

## 9. Measured behavior

From a Linux/TLS soak (`python examples/websocket/soak/run.py all`): about 17.5 KB heap and 4.4 goroutines per idle connection; a 30-minute soak with no message loss, flat goroutines and no readiness flaps; Redis stopped for 30 s and for 5 min recovered in 1.6 s and 10.8 s without restarts or dropped sockets. Measure fan-out latency on your own hardware and traffic before setting an SLO.
