# Complete WebSocket v2 example

A runnable reference for the `go-common/v2/websocket` APIs. Each process hosts a net/http WebSocket gateway, a business worker and a notification router; run two processes with the same namespace to exercise cross-node routing. The [cluster example](../cluster/README.md) deploys those roles separately and adds Kafka EventBus.

Session leases are in Redis, with Redis Pub/Sub or NATS Core delivery. Business commands use Redis EventBus by default; memory EventBus is a process-local development option. The example never changes process-global manager, handler, authorization, pub/sub or EventBus driver defaults.

## Files

| File | Demonstrates |
|---|---|
| [main.go](main.go) | CLI settings, signal handling, HTTP admission and shutdown |
| [app.go](app.go) | Explicit Redis/NATS, registry, Gateway, Router, EventBus, bridge and Manager ownership |
| [auth.go](auth.go) | Environment credentials mapped to trusted tenant/user/device identities; room and event policy |
| [handlers.go](handlers.go) | Validation, local/Business dispatch, user/session/room sends, readiness and admin endpoints |
| [intake.go](intake.go) | Stopping publication from existing sockets before draining EventBus |
| [client/main.go](client/main.go) | Scripted walkthrough, room listener and admin notification producer |
| [compose.yaml](compose.yaml) | Local Redis and optional NATS |
| [app_test.go](app_test.go) | Two-gateway routing, tenant isolation, dedupe, real NATS callbacks and lifecycle |

## Start dependencies

Run every command from the repository root.

```bash
docker compose -f examples/websocket/v2/compose.yaml up -d
docker compose -f examples/websocket/v2/compose.yaml exec redis redis-cli ping   # wait for PONG
```

Redis is on **127.0.0.1:16379**. For NATS delivery also start the optional profile:

```bash
docker compose -f examples/websocket/v2/compose.yaml --profile nats up -d
```

NATS is on **127.0.0.1:14222**; JetStream is not needed because business EventBus still uses Redis. The ports deliberately differ from other examples and integration tests. Brokers are published only on loopback and have no production authentication, TLS or persistence: use deployment-managed credentials, TLS and persistence outside local development. Removing the containers removes their data.

## Credentials and identities

Generate credentials once and give the same environment to every server and client terminal; do not regenerate them per gateway.

```bash
export WS_V2_ALICE_TOKEN="$(openssl rand -hex 32)"
export WS_V2_ALICE_PHONE_TOKEN="$(openssl rand -hex 32)"
export WS_V2_BOB_TOKEN="$(openssl rand -hex 32)"
export WS_V2_OTHER_TOKEN="$(openssl rand -hex 32)"
export WS_V2_ADMIN_TOKEN="$(openssl rand -hex 32)"
export WS_V2_BROKER_KEY="$(openssl rand -hex 32)"
export WS_V2_TOKEN="$WS_V2_ALICE_TOKEN"
```

PowerShell 7 (assignments do not print the values):

```powershell
$env:WS_V2_ALICE_TOKEN = [Convert]::ToHexString([Security.Cryptography.RandomNumberGenerator]::GetBytes(32))
# repeat for WS_V2_ALICE_PHONE_TOKEN, WS_V2_BOB_TOKEN, WS_V2_OTHER_TOKEN, WS_V2_ADMIN_TOKEN, WS_V2_BROKER_KEY
$env:WS_V2_TOKEN = $env:WS_V2_ALICE_TOKEN
```

Keep real credentials in your environment or secret manager, never in repository files or command arguments. At least one client credential and a separate admin credential are required; all credentials must be unique and at least 32 bytes.

`WS_V2_BROKER_KEY` (at least 32 bytes, identical on every gateway) signs each delivery command and result with HMAC-SHA256. A node will not start without it and rejects broker messages that are unsigned or signed with another key, so other publishers on the same Redis or NATS cannot inject frames into client sockets. It is defence in depth: still give the broker per-service ACLs and TLS.

| Server credential | Trusted tenant | User | Stable session |
|---|---|---|---|
| `WS_V2_ALICE_TOKEN` | demo | alice | desktop |
| `WS_V2_ALICE_PHONE_TOKEN` | demo | alice | phone |
| `WS_V2_BOB_TOKEN` | demo | bob | desktop |
| `WS_V2_OTHER_TOKEN` | other | alice | desktop |
| `WS_V2_ADMIN_TOKEN` | admin HTTP access only | — | — |

The server defines these identities; URL parameters and client JSON cannot. `AccountID` is a server-derived tenant member account. Demo identities expire one hour after the process starts, after which credentials are rejected and existing sockets closed through `Identity.ExpiresAt`. Replace this static lookup with verified sessions or JWTs, revocation and membership policy for production.

The policy permits only the authenticated tenant's `<tenant>:lobby` room. A normal socket may notify its own user or its current session; sending to arbitrary targets needs the separate admin credential. The same credential on a second gateway is the same stable device session and causes a location takeover, so use the phone credential for a second independent Alice device.

## Run one gateway

With the credentials in both terminals:

```bash
go run ./examples/websocket/v2 -addr=127.0.0.1:8090          # server
go run ./examples/websocket/v2/client -mode=script           # client
```

The client authenticates with `WS_V2_TOKEN`, then requests session information, joins the lobby, pings, sends a room message, notifies all of its devices, notifies its current session, submits a business command, waits for the routed completion, leaves the room and closes normally. Each step waits for its protocol response, and background notifications are printed as JSON. The server never prints tokens, credential-bearing URLs or message payloads.

For a one-shell Bash run, build the server so its PID is the real binary, then stop it gracefully:

```bash
go build -o "${TMPDIR:-/tmp}/ws-v2-demo" ./examples/websocket/v2
"${TMPDIR:-/tmp}/ws-v2-demo" -addr=127.0.0.1:8090 &
GATEWAY_PID=$!
go run ./examples/websocket/v2/client -mode=script
kill -TERM "$GATEWAY_PID"
wait "$GATEWAY_PID"
```

On Windows use foreground terminals and Ctrl+C to exercise the signal and shutdown path. `go run ... -h` prints the flags without credential values.

## Two gateways, two devices

Start a second gateway with the same namespace and credentials, keep Alice's desktop listening on gateway A, and send from Alice's phone on gateway B:

```bash
go run ./examples/websocket/v2 -addr=127.0.0.1:8091

export WS_V2_TOKEN="$WS_V2_ALICE_TOKEN"
go run ./examples/websocket/v2/client -mode=listen -url=ws://127.0.0.1:8090/ws

export WS_V2_TOKEN="$WS_V2_ALICE_PHONE_TOKEN"        # another terminal
go run ./examples/websocket/v2/client -mode=script -url=ws://127.0.0.1:8091/ws
```

The desktop receives the phone's room messages and user notifications; a session notification and the business completion go only to the originating phone session. Bob may join `demo:lobby` with his own credential. The other tenant's Alice must use `-room=other:lobby` and receives nothing from the demo tenant. In PowerShell select credentials with `$env:WS_V2_TOKEN = $env:WS_V2_ALICE_PHONE_TOKEN`.

Switch delivery without changing the EventBus broker:

```bash
go run ./examples/websocket/v2 -addr=127.0.0.1:8090 -delivery=nats
```

Every gateway in a namespace must use the same delivery backend and prefix. Redis is still needed for leases and for Redis EventBus. `-eventbus=memory` is process-local only: no restart persistence and no cluster-wide consumer competition.

## External notifications

The notification producer uses `WS_V2_ADMIN_TOKEN` and opens no WebSocket:

```bash
# Every demo/alice device. Repeat with the same ID to exercise dedupe.
go run ./examples/websocket/v2/client -mode=notify -user=alice -message-id=demo-notification-1
# One specific device.
go run ./examples/websocket/v2/client -mode=notify -user=alice -session=phone
# Every local member across all gateways hosting this room.
go run ./examples/websocket/v2/client -mode=notify -user='' -room=demo:lobby
```

The HTTP equivalent is `POST /admin/notifications` with admin bearer authorization (omit `session_id` to target all of a user's devices):

```json
{"message_id":"logical-notification-42","tenant_id":"demo","user_id":"alice","session_id":"phone","text":"hello"}
```

For a room, omit `user_id` and `session_id` and set `room_id`; mixing selectors is a 400. Successful routing returns 200 with `message_id` and the `DeliveryResult`. Unknown, partial or unavailable delivery returns 503 **with the result**, which does not mean no recipient accepted anything: retry the same message ID and payload. Offline returns 200 with `Offline` set; no offline inbox is kept.

## HTTP and WebSocket contract

| HTTP route | Authorization | Purpose |
|---|---|---|
| `GET /ws` | Client bearer credential; default same-origin policy | Upgrade and attach the trusted identity |
| `GET /livez` | Public | Process liveness |
| `GET /readyz` | Public | Intake state, manager readiness and EventBus ping |
| `GET /admin/stats` | Admin bearer | Manager, gateway and router snapshots; no per-shard identifier map |
| `POST /admin/notifications` | Admin bearer | User/session/room routing with a bounded JSON body |

A browser cannot set this example's `Authorization` header: use the Go client, or design verified cookie or ticket authentication, and never move long-lived bearer credentials into URLs or disable the origin policy.

Incoming envelope: `{"type":"event.name","data":{...}}`.

| Event | Data | Result |
|---|---|---|
| `session.info` | `{}` | `session.info` with the server-selected identity and `shard_id` |
| `system.ping` | `{}` | `system.pong` |
| `room.join` / `room.leave` | `{"room_id":"demo:lobby"}` | `room.joined` / `room.left` |
| `chat.send` | `{"room_id":"demo:lobby","text":"hello"}` | `chat.message` to room members, `chat.sent` with recipient counts to the sender |
| `notify.user` | `{"text":"hello"}` | Notification to the user's devices, then `notify.user.sent` |
| `notify.session` | `{"text":"hello"}` | Notification only to the current session, then `notify.session.sent` |
| `business.echo` | `{"text":"work"}` | EventBus command; the worker publishes `business.completed` through the bridge and router |

Text is limited to 512 characters, event data to 2 KiB, inbound frames to 8 KiB and admin bodies to 4 KiB. Payload decoding rejects unknown fields and trailing JSON. Core counts invalid, unknown and unauthorized envelopes rather than acknowledging them automatically, so malformed input may get no response; local handler errors produce an error frame with a generic code. A successful handler response is not a client-receipt guarantee for every routed recipient.

## Business work and shutdown

`app.go` opens EventBus with `WithTransport`, declares the bridge before `Bus.Start`, registers a `ws.command` worker and wires `Dispatch: Business` through `CommandPublisher`. For Redis it uses `WithEventLayoutTargeted` and short bounded polls for the notification topology. Every gateway hosts the same `realtime-router` subscriber group, so Redis EventBus instances compete for notifications while delivery stays targeted by leases.

The echo worker has no external side effect and uses a stable command-derived notification ID. Real business writes need application idempotency, outbox and inbox. Redis persistence depends on its deployment, and memory EventBus is process-local. Gateway dedupe is bounded, in memory and generation-scoped; neither transport provides client ACK, replay or an offline inbox.

On Ctrl+C or SIGTERM:

1. Mark readiness false; reject upgrades, admin publication and new socket events.
2. Stop `CommandPublisher` admission and wait for in-flight publications.
3. Drain accepted command and notification deliveries, then drain EventBus while routing and sockets still work.
4. Drain the Manager's accepted outbound queues, keeping timeout and force-close errors and counters.
5. Close Gateway and transport (retrying a timed-out gateway close once with a fresh budget), then release the Redis and NATS clients. Cleanup failures stay in the process result.

Each phase gets a fresh context of drain-timeout plus one second, and the HTTP phase has its own five seconds, so total shutdown can span several budgets. `DrainTopology` pauses local intake and waits for already accepted deliveries, not the whole distributed backlog; remaining durable work needs another consumer or a restart, plus application resynchronization. Core's drain guarantee covers accepted outbound queue entries, not every business publication or client receipt.

## Settings

| Flag | Default |
|---|---|
| `-addr` | `127.0.0.1:8090` |
| `-namespace` | `ws-v2-demo` |
| `-delivery` | `redis` (alternative `nats`) |
| `-eventbus` | `redis` (alternative `memory`) |
| `-registry-concurrency` | 32 |
| `-dedupe-capacity` | 100000, divided across cache stripes |
| `-lease-ttl` / `-renew-interval` | 30s / 10s |
| `-drain-timeout` | 5s outbound budget |
| `-room-node-index` | false; explicit rollout opt-in |

Broker URLs may carry credentials, so they are environment-only: `WS_V2_REDIS_URL` (default `redis://127.0.0.1:16379/0`) and `WS_V2_NATS_URL` (default `nats://127.0.0.1:14222`). A `rediss://` URL keeps certificate verification on. The Redis client enables `ContextTimeoutEnabled` and bounded dial, read and write timeouts.

Demo limits (not capacity claims): 2,000 node-local connections, 4 per user, 100 per account, 500 per tenant, 8 rooms per connection, a 64-message send queue, four executor partitions and 16 supervised handlers. Core quotas use raw identity values, so the demo's two tenant-local `alice` IDs share one per-user quota on a node, while routing stays tenant-scoped. Choose globally unique IDs, or an intentional shared-quota policy, in production.

Indexed room reads may be enabled for a new isolated namespace, or after every writer is upgraded and old memberships have expired or refreshed; keep compatibility reads during a mixed-version rollout. See [room lookup and node index rollout](../../../websocket/routing/README.md#room-lookup-and-node-index-rollout).

## Verification and cleanup

```bash
go test ./examples/websocket/v2/...
go test -race -count=10 ./examples/websocket/v2/...
go vet ./examples/websocket/v2/...
```

The tests cover Redis delivery with memory and Redis EventBus, and real embedded NATS Core delivery with Redis EventBus; Redis is miniredis, so no external broker or credentials are needed. They exercise query-identity spoofing, tenant isolation, user/session/room routing, duplicate notification IDs, room leave, the business round trip, admin separation, body and target limits, and shutdown. Validate real Redis, TLS, failover and workloads separately before deployment.

After stopping the example processes:

```bash
docker compose -f examples/websocket/v2/compose.yaml --profile nats down
```

See the [module guide](../../../websocket/README.md) for API defaults, guarantees, adapter integration and profiling.

## Best Practices

- Generate unique credentials of at least the documented length per environment and keep them in the environment or a secret manager, never in files or command arguments.
- Keep the admin credential separate from client credentials.
- Broker URLs may carry credentials, so they are environment-only; `rediss://` keeps certificate verification.
- Browsers cannot set the `Authorization` header: use verified cookie or ticket authentication, never long-lived bearer tokens in URLs.
- Every gateway in a namespace must use the same delivery backend and prefix; the memory EventBus is process-local only.
