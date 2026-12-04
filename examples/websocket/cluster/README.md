# Gateway / worker / router example

Runs the WebSocket module as separate processes: gateways hold the connections, workers run business logic, routers deliver notifications to the gateways that host the recipients. EventBus (Redis Streams, NATS JetStream or Kafka) carries the business work; Redis Pub/Sub or NATS Core carries targeted delivery; Redis always holds the session and room registry.

## Roles and drivers

| Role | Responsibility |
|---|---|
| `gateway` | Authenticates clients, manages connections, shards and rooms, registers sessions, runs local handlers or publishes business commands, enqueues payloads and writes socket frames |
| `worker` | Instances compete for task `ws.command`, run the business logic and publish event `ws.notification` |
| `router` | Instances share subscriber group `realtime-router`, split `ws.notification` processing, resolve locations and deliver to the destination gateways |
| `publish` | External producer that publishes a user or room notification through EventBus |
| `load` | Calls the Router directly to measure the round trip to gateway enqueue; bypasses business tasks and events |

| `-eventbus-driver` | `-delivery-driver` | Business task/event | Targeted delivery | Registry |
|---|---|---|---|---|
| `redis` | `redis` | Redis Streams | Redis Pub/Sub | Redis |
| `redis` | `nats` | Redis Streams | NATS Core | Redis |
| `nats` | `redis` | NATS JetStream | Redis Pub/Sub | Redis |
| `nats` | `nats` | NATS JetStream | NATS Core | Redis |
| `kafka` | `redis` | Kafka | Redis Pub/Sub | Redis |
| `kafka` | `nats` | Kafka | NATS Core | Redis |

Select the two independently; the `-broker redis|nats` shorthand sets the default for whichever is omitted. Kafka is an EventBus backend only, not a delivery backend. JetStream is needed only when EventBus uses NATS, so Kafka + NATS delivery works with a plain NATS Core server. Each gateway uses two fixed delivery subscriptions per node incarnation, independent of connection count, and gateways never connect to each other.

## Flows

### Overall

```mermaid
flowchart TD
    CA["Client A"] -->|"WebSocket frame"| GA["Gateway A: authenticate, validate, authorize"]
    CB["Client B"] -->|"WebSocket connection"| GB["Gateway B: connection manager"]
    GA --> D{"Dispatch policy"}
    D -->|"Local: room.join / chat.send"| L["Local handler through bounded executor"]
    D -->|"Business: business"| B["EventBus Bridge: connection identity"]
    B --> T["EventBus Task: ws.command"]
    T --> W["Business worker group"]
    W -->|"PublishNotification"| E["EventBus Event: ws.notification"]
    P["External producer: role publish"] --> E
    E --> R["Subscriber group: realtime-router"]
    R -->|"Resolve user/session or room nodes"| REG[("Redis Session/Room Registry")]
    REG -->|"Destination nodes"| R
    R --> X["Targeted transport: Redis Pub/Sub or NATS Core"]
    L -->|"chat.send: direct Router call"| RLOCAL["Router in gateway process"]
    RLOCAL --> REG
    REG --> RLOCAL
    RLOCAL --> X
    X -->|"DeliveryCommand for node A"| IA["Gateway A: validate target, lease, generation, dedupe"]
    X -->|"DeliveryCommand for node B"| IB["Gateway B: validate target, lease, generation, dedupe"]
    IA --> QA["Per-connection outbound queues at A"]
    IB --> QB["Per-connection outbound queues at B"]
    QA -->|"write pump / text frame"| CA
    QB -->|"write pump / text frame"| CB
```

User and session delivery targets only the nodes hosting the resolved sessions; room delivery targets nodes with room members; nothing is broadcast to every node. `room.join` updates local and Redis membership and replies `room.joined` through the connection queue, without EventBus.

### Business: client → worker → notification → client

```mermaid
sequenceDiagram
    participant C as Client
    participant G as Source gateway
    participant EB as EventBus
    participant W as Business worker
    participant R as Realtime router group
    participant REG as Redis Registry
    participant X as Targeted transport
    participant DEST as Destination gateway

    C->>G: Frame type=business, data=payload
    G->>G: Validate, authorize, rate/admission limits
    G->>EB: Enqueue Task ws.command through bridge
    Note over G,EB: Tenant/User/Account/Session come from authenticated identity
    EB->>W: One worker receives the task
    W->>W: Execute business logic
    W->>EB: Publish Event ws.notification
    Note over W,EB: WebSocket payload has type=business.completed
    W-->>EB: Task handler succeeds and EventBus settles task
    EB->>R: One instance in group realtime-router receives the event
    R->>REG: Resolve tenant + user and current sessions
    REG-->>R: Locations with node, shard, session, generation
    R->>X: DeliveryCommand, with sessions grouped by node
    X->>DEST: Deliver to the gateway hosting the sessions
    DEST->>DEST: Validate destination, expiry, generation, dedupe
    DEST->>DEST: Enqueue payload in connection queues
    DEST-->>X: DeliveryResult after enqueue
    X-->>R: Enqueued or partial/error results
    alt Enqueued or user offline
        R-->>EB: Event handler succeeds and EventBus settles event
    else Queue full, unavailable, or unknown
        R-->>EB: Handler returns an error
        EB->>EB: Retry according to policy then move to DLQ after attempts are exhausted
    end
    DEST-->>C: Write pump sends frame when processing the queue
```

The destination gateway may be the source gateway or, after a reconnect, a different node. Once EventBus accepts a task, the worker keeps processing it even if the client disconnects. The example worker just echoes the payload; a real one runs business logic and manages DB transactions and outboxes. The EventBus event is `ws.notification`; `business.completed` is the `type` of the frame sent to the client. Custom events such as `order.completed` can be added with `bridge.Mapping`, which this example does not register.

### Chat room: local handler → room across nodes

```mermaid
sequenceDiagram
    participant A as Client A
    participant GA as Gateway A
    participant REG as Redis Registry
    participant X as Targeted transport
    participant GB as Gateway B
    participant B as Client B

    A->>GA: room.join, room_id=demo:room
    GA->>REG: Publish session membership in the room
    GA-->>A: room.joined after successful join
    B->>GB: room.join, room_id=demo:room
    GB->>REG: Publish session membership in the room
    GB-->>B: room.joined after successful join
    A->>GA: chat.send, room_id=demo:room, text=hello
    GA->>GA: Local handler creates payload type=chat.message
    GA->>REG: Router.SendToRoom resolves nodes hosting the room
    REG-->>GA: Node A and node B
    GA->>X: DeliveryCommand for each node
    X->>GA: Room delivery at A
    X->>GB: Room delivery at B
    GA->>GA: Fan out to all local shards with room members
    GB->>GB: Fan out to all local shards with room members
    GA-->>X: Enqueue results and recipient counts at A
    GB-->>X: Enqueue results and recipient counts at B
    X-->>GA: Router aggregates results
    GA-->>A: Write pump sends chat.message
    GB-->>B: Write pump sends chat.message
```

`chat.send` uses targeted transport directly and does not publish `ws.command` or `ws.notification`; "Local" describes where the callback runs, and it may still call Redis and the broker. To route chat through a business worker for persistence or moderation, register the matching dispatch policy and worker.

### Reconnect: a session moves to another gateway

```mermaid
sequenceDiagram
    participant C as Client with the same session ID
    participant A as Gateway A
    participant REG as Redis Registry
    participant B as Gateway B
    participant R as Router
    participant X as Targeted transport

    C->>A: Connect with tenant + user + session
    A->>REG: Register location A, generation g1
    C--xA: Connection lost
    C->>B: Reconnect with the same tenant + user + session
    B->>REG: Register location B, generation g2
    REG-->>B: New location replaces the previous location
    A->>REG: Old cleanup with generation g1
    REG-->>A: Preserve registration g2
    R->>REG: Resolve when a new notification arrives
    REG-->>R: Gateway B, generation g2
    R->>X: DeliveryCommand to B
    X->>B: Validate generation g2 and enqueue
    B-->>X: DeliveryResult
    X-->>R: Enqueue result
    B-->>C: Write pump sends frame
```

If the location changes between resolution and delivery, a `stale` or `not_found` result triggers up to two re-resolves. Fencing does not synchronously revoke every old connection: a superseded session is closed on the old node when renewal detects the new generation. Without a supplied session ID, the gateway creates a new ID per connection and does not assume two connections are the same device.

### Delivery guarantees

- `enqueued` means accepted into a gateway queue. Socket writes or client receipt can still fail, and the order of the enqueue ACK relative to the socket write depends on scheduling.
- A missing result is `unknown`. Retries reuse the same message ID; dedupe has TTL and capacity limits and is not exactly-once.
- Offline is a terminal bridge outcome, so the EventBus handler succeeds. There is no offline inbox, reconnect replay or client ACK.
- The Redis registry is required even with NATS. An expired lease stops new admission and delivery at that gateway until renewal succeeds.

## Run it

Requires Redis for the registry. Use the same drivers, addresses and namespace for every role, and run each command in its own terminal. Replace `-broker redis` with `-broker nats` for NATS (JetStream needed only when EventBus uses NATS).

```bash
export WS_EXAMPLE_CLIENT_TOKEN=local-demo-token
export WS_EXAMPLE_BROKER_KEY="$(openssl rand -hex 32)"   # >= 32 bytes, identical for every role

go run ./examples/websocket/cluster -broker redis -role gateway -addr 127.0.0.1:8080
go run ./examples/websocket/cluster -broker redis -role gateway -addr 127.0.0.1:8081
go run ./examples/websocket/cluster -broker redis -role worker
go run ./examples/websocket/cluster -broker redis -role router
```

| Flag | Default | Purpose |
|---|---|---|
| `-role` | `gateway` | `gateway`, `worker`, `router`, `publish` or `load` |
| `-broker` | `redis` | Shorthand for both drivers below |
| `-eventbus-driver` / `-delivery-driver` | from `-broker` | Select each independently |
| `-kafka` | `127.0.0.1:9092` | Comma-separated Kafka brokers |
| `-redis` / `-nats` | `127.0.0.1:6379` / NATS default | Registry (and Redis delivery) address / NATS URL |
| `-namespace` | `eventbus`, `ws-example` | Isolates EventBus topologies and routing resources |
| `-addr` | `127.0.0.1:8080` | Gateway HTTP address |
| `-tenant`, `-user`, `-room`, `-text`, `-count` | `demo`, `alice`, —, `hello`, `1000` | Targets and sample count for `publish` and `load` |
| `-config` | `WS_EXAMPLE_CONFIG` | Optional shared config for gateway limits |

### Kafka EventBus with NATS delivery

With Kafka, Redis and a NATS Core server running:

```bash
export WS_EXAMPLE_CLIENT_TOKEN=local-demo-token
export WS_EXAMPLE_BROKER_KEY="$(openssl rand -hex 32)"

go run ./examples/websocket/cluster -eventbus-driver kafka -delivery-driver nats -kafka 127.0.0.1:9092 -namespace kafka-demo -role gateway -addr 127.0.0.1:8080
go run ./examples/websocket/cluster -eventbus-driver kafka -delivery-driver nats -kafka 127.0.0.1:9092 -namespace kafka-demo -role gateway -addr 127.0.0.1:8081
go run ./examples/websocket/cluster -eventbus-driver kafka -delivery-driver nats -kafka 127.0.0.1:9092 -namespace kafka-demo -role worker
go run ./examples/websocket/cluster -eventbus-driver kafka -delivery-driver nats -kafka 127.0.0.1:9092 -namespace kafka-demo -role router
```

Use `-delivery-driver redis` for Redis Pub/Sub delivery.

```mermaid
flowchart LR
    W["Business worker"] --> K["EventBus Kafka: ws.notification"]
    K --> R["Subscriber group: realtime-router"]
    R -->|"Resolve sessions or room nodes"| REG[("Redis Registry")]
    REG -->|"Destination gateways"| R
    R --> T["NATS Core or Redis Pub/Sub"]
    T --> G["Destination gateway"]
    G --> Q["Connection queue and write pump"]
    Q --> C["Client"]
```

Kafka controls durable business processing, consumer groups and retry/DLQ; the router bridges that to the delivery transport, and brokers never forward messages to each other. `WithEventLayoutTargeted` configures Kafka subscriber retry isolation, not gateway destinations.

### Publication dedupe policy

The bridge defaults to `DedupeRequired`, which keeps confirmed producer-side dedupe on Memory, Redis and NATS. Built-in buses implement `eventbus.CapabilityProvider`, so a driver without dedupe makes the bridge reject this policy at construction, before any topology is declared.

Kafka has no confirmed publication dedupe, so the example sets `bridge.DedupeDisabled` for Kafka and logs that choice. Stable message IDs and bounded gateway dedupe stay active, but a producer retry can publish a duplicate command or event, so business handlers need idempotency or inbox handling (and an outbox when the DB write and publication must be atomic). This is not exactly-once processing or a client-receipt guarantee.

```go
integration, err := bridge.New(bridge.Config{
    Bus: kafkaBus, // An EventBus opened with the Kafka driver.
    Router: router, // A routing.Router using Redis or NATS targeted delivery.
    PublicationDedupe: bridge.DedupeDisabled,
    NotificationOptions: []eventbus.EventOption{
        kafkadriver.WithEventLayoutTargeted(),
    },
})
if err != nil {
    return err
}
// Register task handlers/mappings before kafkaBus.Start(startupCtx).
```

## Connect and send

Two interactive clients on different gateways:

```bash
go run ./examples/websocket/client -url ws://127.0.0.1:8080/ws -tenant demo -user alice -session alice-device -token local-demo-token -probe=false
go run ./examples/websocket/client -url ws://127.0.0.1:8081/ws -tenant demo -user bob -session bob-device -token local-demo-token -probe=false
```

On both, `/join demo:room`; then `/chat demo:room hello` on one reaches both, across shards and nodes. This gateway supports only `room.join`, `chat.send` and `business`; other commands of the interactive client are not implemented here.

Publish through EventBus to a user or room:

```bash
go run ./examples/websocket/cluster -broker redis -role publish -tenant demo -user alice -text hello
go run ./examples/websocket/cluster -broker redis -role publish -tenant demo -room demo:room -text hello
# Kafka example: same driver and namespace flags as the gateway
go run ./examples/websocket/cluster -eventbus-driver kafka -delivery-driver nats -kafka 127.0.0.1:9092 -namespace kafka-demo -role publish -tenant demo -user alice -text hello
```

To exercise the business worker, send this frame from any WebSocket client:

```json
{"type":"business","data":{"action":"example"}}
```

The worker publishes `ws.notification` carrying a `business.completed` payload, and the router sends it to the user's current sessions. Reconnect `alice-device` on port 8081 and publish again to see the location move. Nothing is stored if Alice is offline.

## Measure

Enqueue round-trip p95/p99 with connected clients:

```bash
go run ./examples/websocket/cluster -broker redis -role load -tenant demo -user alice -count 10000
go run ./examples/websocket/cluster -broker nats  -role load -tenant demo -room demo:room -count 10000
```

`load` rejects offline or partially failed samples instead of counting them as throughput. It measures routing through the broker to gateway enqueue, including the registry lookup, but not client receipt. For client-receipt latency use the fan-out scenario of the load generator against a gateway (its default `system.ping` scenario is not implemented by this gateway):

```bash
go run ./examples/websocket/loadtest -target=ws://127.0.0.1:8080/ws -scenario=fanout -connections=100 -group-size=5 -messages=60 -rate=1
```

Set `WS_EXAMPLE_CLIENT_TOKEN` for the load client to the gateway credential. Groups include the sender, so this command expects 30,000 receipts. One invocation targets one endpoint; spread sockets across gateways with a load balancer to exercise cross-node room delivery. For connection churn and socket workloads use the [load generator](../README.md#load-generator).

Gateways expose aggregate metrics at `GET /admin/stats`, authenticated with `WS_EXAMPLE_ADMIN_TOKEN` in an `Authorization: Bearer` header (every request is denied while the variable is unset). Snapshots hold manager queue, handler and runtime statistics, gateway `LeaseFailures`, `UnregisterFailures`, `UnregisterRetries`, `Enqueued` and `Rejected`, and router counters, without per-shard identity keys. `Enqueued` confirms gateway admission, not client receipt. Keep this endpoint on an internal network.

## Gateway limits

Without a config file the gateway keeps the core defaults, with handshake limits of 1,000/s, burst 2,000 and 100 per IP, wired per instance. To apply the shared example's queue, concurrency and connection limits, start the gateway with `-config=examples/websocket/config.yaml` (or `WS_EXAMPLE_CONFIG`) and use `WS_EXAMPLE_` overrides. Broker, role and address flags and the gateway's token variables stay authoritative. For 1,000 clients from one IP use `-config=examples/websocket/config.loadtest.yaml` on both the gateway and the load test.

Clients should reuse a stable session ID per logical device. Replacement and targeted session lookup use Redis `HGET` fast paths, and admission below quota avoids a full scan; user-wide resolution returns all live sessions and admission at quota can scan expired entries. Expired metadata is removed on demand and may remain in Redis until touched. Manager shutdown handles gateway session and room cleanup, so examples must not delete registry records themselves: that could race with reconnect ownership fencing.

This is a local demonstration: one bearer token lets a client choose its identity through query parameters. Production authentication must derive tenant, user and session from a verified token and apply room and business authorization in the application.

## Verification

```bash
go test ./examples/websocket/cluster ./websocket/integration/eventbus
go test -tags=integration -count=1 ./examples/websocket/cluster ./websocket/integration/eventbus
WS_KAFKA_INTEGRATION=1 WS_KAFKA_BROKERS=127.0.0.1:9092 go test -race -tags=integration -count=1 ./examples/websocket/cluster ./websocket/integration/eventbus
WS_KAFKA_INTEGRATION=1 WS_KAFKA_BROKERS=127.0.0.1:9092 go test -tags=integration -run TestProvisioningBypassesCachedMissingLayoutTopic ./eventbus/driver/kafka
```

Kafka cases are skipped unless `WS_KAFKA_INTEGRATION=1`; once enabled, a broker failure fails the test. Use a disposable Kafka broker: the example test creates temporary topics under unique namespaces, so dispose of the broker afterwards. Redis and NATS servers are started locally by the test fixtures. The Kafka bridge test covers queue-full retry, a lost result after enqueue, reconnect fencing and rooms across gateways. Kafka delayed retry uses the driver's scheduler and is not an immediate realtime fallback. The end-to-end matrix also covers the mixed Redis/NATS configurations and the `-broker` shorthand.

## Best Practices

- Redis is required for the session registry even when NATS delivers messages.
- Reuse a stable session ID per logical device and the same drivers, addresses and namespace on every role.
- A missing result is `unknown`; retries reuse the message ID, and dedupe is bounded and not exactly-once.
- This gateway trusts a bearer token for identity selection: production must derive tenant, user and session from a verified token.
- Use a disposable Kafka broker for the integration tests.
