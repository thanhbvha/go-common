# EventBus v2 reference

For the recommended learning path and a runnable v2 walkthrough, start with the
[module guide](../README.md). This reference retains the detailed driver setup,
configuration, capability, naming and extension contracts.

`eventbus` is a transport-neutral, at-least-once task and event delivery engine
for Go services. It provides one public API over bounded in-memory delivery,
Redis Streams, NATS JetStream, and Kafka while keeping each transport's real
durability, ordering, settlement, scheduling, and administration guarantees
explicit.

The package supports two different topology kinds:

- **Tasks** use competing consumers. Each delivery attempt is handled by one
  member of one worker group.
- **Events** use named fan-out subscriber groups. Every named subscriber group
  receives and settles its own logical delivery independently.

EventBus is not an exactly-once transaction coordinator. Every handler must be
idempotent because duplicate delivery is valid after crashes, lease expiry,
consumer rebalance, network ambiguity, or settlement retry.

## Features

- Explicit task and event topology declaration.
- Producer-only, consumer-only, and combined process layouts.
- Bounded worker pools and bounded per-consumer prefetch queues.
- At-least-once ACK, retry, and dead-letter settlement.
- Constant, exponential, and handler-selected retry delays.
- Delayed publication with transport-specific durable schedulers.
- Typed payload handlers and middleware.
- Handler timeout, panic recovery, lease heartbeat, and poison-message guards.
- Publication IDs and confirmed deduplication where supported.
- Broker ordering keys and separate process-local concurrency keys.
- Process-local rate limiting and keyed concurrency control.
- Non-atomic bounded batch publication with accepted-prefix results.
- Graceful bus drain and topology-level pause, drain, and resume.
- Statistics, DLQ administration, scheduler health, metrics, logging, and
  tracing hooks.
- Versioned, collision-safe broker resource names.
- Memory, Redis Streams, NATS JetStream, and Kafka drivers.

## Delivery Contract

The core contract is **at least once**:

- A durable driver reports publication success only after the broker confirms
  acceptance.
- A publication error means acceptance failed or is ambiguous. The caller must
  not assume that no message was accepted.
- A delivery has one terminal decision: ACK, retry, or dead letter.
- Retry and DLQ destinations are made durable before the source is acknowledged
  or committed.
- Failed settlement leaves the source eligible for redelivery where the broker
  permits it.
- Dedupe narrows producer duplicate windows but does not make handler side
  effects exactly once.
- Global ordering is not guaranteed. Ordering exists only within a scope a
  driver explicitly advertises.

## Architecture

```text
application
    |
    | DeclareTask / DeclareEvent / HandleTask / Subscribe
    v
eventbus.Bus
    |
    +-- encode and validate envelope
    +-- inject trace propagation
    +-- enforce payload and dedupe policy
    +-- run bounded consumer sessions and worker pools
    +-- classify handler outcome
    +-- request one ACK / retry / DLQ settlement
    |
    v
transport.Transport
    |
    +-- memory
    +-- Redis Streams
    +-- NATS JetStream
    +-- Kafka
```

The wiring path is:

```text
eventbus.Open
    -> explicit WithTransport, or registry lookup by Config.Driver
    -> engine
    -> eventbus/transport contract
    -> selected driver
```

Prefer explicit transport injection for deployment-oriented wiring. It makes
client ownership clear, avoids process-global default initialization order, and
allows multiple isolated buses in one process. EventBus can be adopted directly
for greenfield services. Production approval still depends on the selected
broker configuration and each deployment's capacity, fault, security, rollback,
and soak evidence.

## Installation

```bash
go get github.com/thanhbvha/go-common/v2
```

The module uses the Go version declared in the repository's `go.mod` (currently
Go 1.26.11). Three different version boundaries exist and must not be confused:
the Go module (`/v2`), the broker resource naming scheme (v2) and the wire
envelope (v3).

## Runnable Examples

From the repository root:

```powershell
go run ./examples/eventbus/v2
```

This finite, broker-free walkthrough demonstrates explicit declarations, typed
validation, task ACK/retry/skip/DLQ, two event groups, publication identity and
dedupe, batch enqueue, delay and run-at, concurrency keys, pause/drain/resume,
DLQ repair/requeue, statistics and shutdown. It checks completion instead of
sleeping for an assumed processing duration. Expected output:

```text
v2 complete: batch=5 duplicate=true task_calls=8 event_groups=2 dlq=0
```

Memory is bounded and process-local: messages, delayed work, dedupe reservations
and DLQ records disappear when the process exits.

Broker-backed, multi-process examples, the statistics/DLQ admin CLI and the
Kafka namespace notes are in the [examples guide](../../examples/eventbus/README.md).
`examples/eventbus/observability/main.go` wires `obs/slog` and `obs/otel` to
`dashboards/grafana-eventbus.json` and `dashboards/alerts.yaml`, and
`examples/eventbus/internal/demo/runtime.go` shows the client ownership order
(close the broker client after draining the bus) with environment-based
credentials.

For alert-by-alert response steps, DLQ triage and upgrade ordering, see the
[operations runbook](../runbook.md).

## Quick Start

The memory driver needs no external service and is suitable for tests and local
development. It is process-local and loses all queued, delayed, dedupe, and DLQ
state when the process exits.

```go
package main

import (
    "context"
    "errors"
    "log"
    "time"

    "github.com/thanhbvha/go-common/v2/eventbus"
    "github.com/thanhbvha/go-common/v2/eventbus/driver/memory"
)

type SendEmail struct {
    UserID string `json:"user_id"`
    To     string `json:"to"`
}

func sendEmail(context.Context, SendEmail) error {
    return nil
}

func run(ctx context.Context) error {
    cfg := eventbus.DefaultConfig()
    cfg.Namespace = "accounts"
    cfg.Concurrency = 8
    cfg.Prefetch = 16
    cfg.MaxAttempts = 5
    cfg.ProcessTimeout = 15 * time.Second

    bus, err := eventbus.Open(cfg, eventbus.WithTransport(memory.New()))
    if err != nil {
        return err
    }
    defer func() {
        drainCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
        defer cancel()
        _ = bus.Drain(drainCtx)
    }()

    if err := bus.DeclareTask("send_email",
        eventbus.WithConcurrency(4),
        eventbus.WithPrefetch(8),
        eventbus.WithMaxAttempts(3),
    ); err != nil {
        return err
    }

    handler := eventbus.Handle(func(ctx context.Context, job eventbus.Job, payload SendEmail) error {
        if payload.UserID == "" || payload.To == "" {
            return eventbus.MarkPermanent(errors.New("invalid email request"))
        }
        return sendEmail(ctx, payload)
    })
    if err := bus.HandleTask("send_email", handler); err != nil {
        return err
    }

    if err := bus.Start(ctx); err != nil {
        return err
    }

    result, err := bus.EnqueueWithResult(ctx, "send_email", SendEmail{
        UserID: "user-123",
        To:     "demo@example.invalid",
    },
        eventbus.WithMessageID("email:user-123:welcome:v1"),
        eventbus.WithDedupeKey("welcome:user-123"),
        eventbus.WithDedupeTTL(24*time.Hour),
        eventbus.WithHeader("correlation-id", "example-correlation"),
    )
    if err != nil {
        return err
    }

    _ = result.ID
    _ = result.Duplicate
    return nil
}

func main() {
    if err := run(context.Background()); err != nil {
        log.Fatal(err)
    }
}
```

Payload decoding is not business validation. Validate required fields,
authorization, tenancy, and ownership inside the handler before performing side
effects.

## Tasks And Events

### Task topology

A task has one logical worker group. Multiple service instances compete for the
same work:

```go
if err := bus.DeclareTask("invoice.generate"); err != nil {
    return err
}
if err := bus.HandleTask("invoice.generate", invoiceHandler); err != nil {
    return err
}
```

Producer-only processes declare the same task but do not attach a handler:

```go
if err := bus.DeclareTask("invoice.generate"); err != nil {
    return err
}
if err := bus.Start(ctx); err != nil { // provisions broker resources
    return err
}
if err := bus.Enqueue(ctx, "invoice.generate", payload); err != nil {
    return err
}
```

Calling `Start` in a producer-only process is recommended because it validates
the complete declaration plan and provisions required broker resources. A
declared topology may be published before `Start` only when the required broker
resources already exist; relying on that is fragile during fresh deployment.

### Event topology

An event is fan-out across named subscriber groups. Every group owns independent
delivery, retry, and DLQ state:

```go
options := []eventbus.EventOption{}
switch driverName {
case "redis":
    options = append(options, redisdriver.WithEventLayoutTargeted())
case "nats":
    options = append(options, natsdriver.WithEventLayoutTargeted())
case "kafka":
    options = append(options, kafkadriver.WithEventLayoutTargeted())
}

if err := bus.DeclareEvent("order.created", options...); err != nil {
    return err
}
if err := bus.Subscribe("order.created", "receipt", receiptHandler); err != nil {
    return err
}
if err := bus.Subscribe("order.created", "audit", auditHandler); err != nil {
    return err
}
```

Two instances using subscriber name `receipt` compete within the same logical
subscriber group. A `receipt` failure does not affect the `audit` group.

Memory events require at least one subscriber group provisioned in the same
process. A producer-only Memory bus cannot preserve an event for a future or
remote subscriber and returns `transport.ErrNotSupported`. Broker-backed
drivers support producer and subscriber processes separated in time or by
process, subject to their retention and provisioning configuration.

The built-in Redis, NATS, and Kafka drivers require their explicit
`WithEventLayoutTargeted` option for event topologies. This marker prevents an
older broadcast-retry layout from silently mixing with subscriber-targeted
retry and DLQ behavior during rolling deployments.

#### Provisioning groups from a producer

A producer-only process does not know which groups will consume later, and a
group created after publication may not receive earlier events. List the
expected groups on the declaration:

```go
bus.DeclareEvent("order.created", append(options,
    eventbus.WithSubscriberGroups("audit", "notify"))...)
```

`Start` calls `EnsureSubscription` for each listed group, even when the process
has no local handler for it, before any consumer runs. Rules:

- The list is order-insensitive and de-duplicated, so the same set declared twice
  is an equal (idempotent) declaration; a different set is
  `ErrConflictingDeclaration`.
- It is valid only on `DeclareEvent`, must be non-empty, and each name follows the
  usual name rules (`ErrInvalidOption` / `ErrInvalidName`). `Subscribe` rejects it.
- It is merged with groups from local `Subscribe`. A local group outside the list
  is still allowed; a group in both is provisioned once.
- No wire or layout change, so no marker option is needed. Keep the list the same
  in every process that declares the event.
- Memory is unchanged: it needs a subscriber in the same process.
- Listing a group provisions durable broker state for it. Remove a group that is
  retired with the driver's own admin tooling (for example Redis
  `RetireSubscription`); dropping it from the list does not delete it.

`Subscribe` can still implicitly declare an event for compatibility. New code
should always call `DeclareEvent` first so provisioning options are explicit and
consistent in every process.

### Declaration rules

- Declare topologies and attach handlers before `Start`.
- Equal repeated declarations are idempotent.
- Conflicting declarations return `ErrConflictingDeclaration`.
- One logical name cannot be both a task and an event in the same bus.
- Duplicate local task handlers and subscriber names are errors.
- Driver-specific options for the wrong transport are rejected.
- Declarations are frozen after startup begins.

## Opening A Bus

### Explicit transport injection

Explicit injection is the recommended production path:

```go
cfg := eventbus.DefaultConfig()
cfg.Namespace = "billing"

bus, err := eventbus.Open(cfg, eventbus.WithTransport(tr))
```

The bus owns the injected transport lifecycle and closes it during `Drain`,
`Stop`, or `Close`. Use a dedicated transport instance per bus. The built-in
Redis, NATS, and caller-owned Kafka constructors do not close the injected
application broker client, so close that client only after the bus has drained.

### Registry construction

Drivers register factories from `init`. Registry construction requires importing
the selected driver and configuring its package-level default client first:

```go
import _ "github.com/thanhbvha/go-common/v2/eventbus/driver/memory"

cfg := eventbus.DefaultConfig()
cfg.Driver = "memory"
bus, err := eventbus.Open(cfg)
```

If a driver was not imported, `Open` returns an unknown-driver error. Redis and
NATS registry factories currently call their panic-on-missing default accessors,
so failing to configure those defaults can panic instead of returning a normal
startup error. Kafka uses a non-panicking lookup. Explicit injection avoids this
failure mode and is preferable for broker-backed applications.

## Driver Setup

### Memory

```go
import "github.com/thanhbvha/go-common/v2/eventbus/driver/memory"

tr := memory.New()
bus, err := eventbus.Open(cfg, eventbus.WithTransport(tr))
```

Memory defaults to bounded capacities of 1,000 ready plus in-flight entries per
task or event subscriber group, 1,000 delayed entries per topology, and 1,000
DLQ records per topology. Capacity rejection is atomic and returns
`transport.ErrCapacityExceeded`; it does not silently drop or partially fan out
an event.

Use memory only when process-local loss is acceptable.

### Redis Streams

```go
import (
    commonredis "github.com/thanhbvha/go-common/v2/redis"
    redisdriver "github.com/thanhbvha/go-common/v2/eventbus/driver/redis"
)

clientCfg := commonredis.DefaultConfig()
clientCfg.Host = "redis.internal"
clientCfg.Port = 6379
client := commonredis.New(clientCfg)
if err := client.Connect(ctx); err != nil {
    return err
}

tr := redisdriver.New(client.Native())
bus, err := eventbus.Open(cfg, eventbus.WithTransport(tr))
// Drain bus before client.Close().
```

Redis requires Redis 6.2 or newer for `XAUTOCLAIM`. For durable operation use an
appropriate persistence and replication configuration and `maxmemory-policy
noeviction`; a default Redis (`appendonly no`) loses the whole stream on a crash
and an asynchronous failover can lose acknowledged messages, with measurements
in [Redis durability and failover](#redis-durability-and-failover). Ready streams are not lossy-trimmed; configure explicit ready,
delayed, and DLQ capacity bounds and monitor `ErrCapacityExceeded`.

Useful Redis topology options include:

```go
redisdriver.WithBatchSize(32)
redisdriver.WithBlock(time.Second)
redisdriver.WithAckWait(2 * time.Minute)
redisdriver.WithDelayBatchSize(200)
redisdriver.WithMaxReadyEntries(1_000_000)
redisdriver.WithMaxDelayedEntries(100_000)
redisdriver.WithMaxDLQEntries(50_000)
redisdriver.WithRetentionMinAge(time.Hour)
```

#### Redis durability and failover

The numbers below were measured on Redis 8.12.0 with disposable servers on
loopback, to replace guesses with evidence. They describe the server, not the
driver; your Redis version and settings decide your result. Re-measure before
relying on a figure.

**Persistence.** 300 `Publish` calls that all returned success, then `kill -9`
and a restart on the same data directory, five times per setting:

| Server setting | Messages lost |
| --- | --- |
| `appendonly no` (**the default**) | 300 of 300, every run |
| `appendonly yes`, `appendfsync everysec` | 0 |
| `appendonly yes`, `appendfsync always` | 0 |

A default Redis keeps the stream only in memory between snapshots, so a crash
loses everything since the last snapshot. Set `appendonly yes`. `everysec`
can still lose up to about one second of writes on a power loss, which a
`kill -9` of the process does not show; `always` closes that at a throughput
cost. The production profile cannot see this setting.

**Failover with an asynchronous replica** (one master, one replica; the link is
cut, the master is killed, the replica is promoted, as Sentinel or Cluster do):

| Scenario | Result |
| --- | --- |
| 150 `Publish` calls succeeded, the link was cut after 100 | the promoted replica holds 100: **50 acknowledged messages lost** |
| 20 messages handled and acked on the master, replica not yet updated | the promoted replica **delivered all 20 again** |

So after a failover Redis can lose messages the producer saw acknowledged, and
can redeliver messages a handler already finished. Handlers must be idempotent
(already required: delivery is at-least-once).

What you can do about it:

- **`WAIT`**: with a healthy replica `WAIT 1 300` returned 1; with the link cut
  it returned 0. The driver does **not** call `WAIT`; an application that must
  know can call it on its own client after publishing. It narrows the window; it
  does not make Redis synchronous.
- **`min-replicas-to-write 1`** (with `min-replicas-max-lag`): with no replica
  attached, `Publish` was refused with `NOREPLICAS` instead of being silently
  accepted. This trades availability for durability: publishing stops when the
  replica is gone.
- **Redis Cluster** replication is also asynchronous; the same loss window
  applies per slot. All keys of one topology share one hash tag, so they live on
  one slot and fail over together.
- Prefer a broker with a replicated log (Kafka, NATS JetStream with replicas >= 3)
  when losing an acknowledged message is not acceptable.

**`WithBatchSize`.** The consumer reads `min(batch_size, Concurrency +
Prefetch)` messages per `XREADGROUP`. The default is 1: one round trip per
message. Throughput of 3,000 messages, 10 workers, prefetch 20:

| Round trip to Redis | default (1) | 4 | 32 |
| --- | --- | --- | --- |
| loopback (~0.06 ms) | 22,772 msg/s | 26,727 | 32,314 |
| ~2.4 ms | 195 | 303 | 368 |
| ~10 ms | 45 | 72 | 86 |

On loopback the default costs little; with real network latency it is
1.6 to 1.9 times slower, and the gain flattens around 32. Because the batch is
capped at `Concurrency + Prefetch`, a small consumer gains little: with 2+2 the
batch is capped at 4 and throughput went from 194 to 275 msg/s over ~2.4 ms.
(The delay was added by a TCP proxy; the "~2.4 ms" is the measured round trip,
not the 0.5 ms that was requested.) A larger batch means one consumer holds
more messages in flight before settling them, so it is a decision; the
production profile only **warns** when the option is unset and
`Concurrency + Prefetch >= 4` (code `redis.batch_size`).

### NATS JetStream

```go
import (
    commonnats "github.com/thanhbvha/go-common/v2/nats"
    natsdriver "github.com/thanhbvha/go-common/v2/eventbus/driver/nats"
)

clientCfg := commonnats.DefaultConfig()
clientCfg.URLs = []string{"nats://nats.internal:4222"}
client := commonnats.New(clientCfg)
if err := client.Connect(ctx); err != nil {
    return err
}

tr := natsdriver.New(client.JetStream())
bus, err := eventbus.Open(cfg, eventbus.WithTransport(tr))
// Drain bus before client.Close().
```

Useful NATS topology options include:

```go
natsdriver.WithReplicas(3)
natsdriver.WithMaxAge(7 * 24 * time.Hour)
natsdriver.WithAckWait(2 * time.Minute)
natsdriver.WithBatchSize(32)
natsdriver.WithFetchTimeout(2 * time.Second)
natsdriver.WithDelayBatchSize(200)
natsdriver.WithDelayLease(30 * time.Second)
natsdriver.WithDuplicateWindow(2 * time.Minute)
```

JetStream stream, consumer, KV, replication, and storage policies determine the
real durability of the deployment.

### Kafka

```go
import (
    commonkafka "github.com/thanhbvha/go-common/v2/kafka"
    kafkadriver "github.com/thanhbvha/go-common/v2/eventbus/driver/kafka"
)

clientCfg := commonkafka.DefaultConfig()
clientCfg.Brokers = []string{"kafka.internal:9092"}
client := commonkafka.New(clientCfg)
if err := client.Connect(ctx); err != nil {
    return err
}

tr, err := kafkadriver.NewWithClient(client)
if err != nil {
    return err
}
bus, err := eventbus.Open(cfg, eventbus.WithTransport(tr))
// Drain bus before client.Close().
```

Use `kafkadriver.NewWithConfig` when the transport should own its producer.
EventBus requires broker-acknowledged production and rejects `acks=0` and
unsupported externally transactional producer configurations.

**Publication dedupe and transactional settlement.** Kafka advertises
`DedupeNone`, so `WithDedupeKey` returns `ErrDedupeUnavailable`. An idempotent
producer only drops retries of one producer session: a restarted process, a
second instance, or an application-level retry sends a new producer ID and the
broker stores the message again (measured on Apache Kafka 3.9.1: one logical
message sent through two idempotent producers is stored twice). A real
reservation needs a durable `(namespace, topology, key)` store outside the log;
use the outbox in `db/messaging` or make the handler idempotent.

Settlement is publish-then-commit and stays that way. A transactional
settlement (`sendOffsetsToTransaction`) was measured and rejected: the
transaction is owned by the whole consumer session, so concurrent workers
cannot each run their own (`BeginTransaction` allows one open transaction),
and a transaction per settle serialises every settlement at about 31 ms
(roughly 32/s) against about 1.7 ms for produce plus offset commit. The
duplicate window it would close (crash between the retry/DLQ publish and the
offset commit) remains covered by handler idempotency, which at-least-once
delivery already requires.

Useful Kafka topology options include:

```go
kafkadriver.WithPartitions(12)
kafkadriver.WithAuxPartitions(2) // DLQ and delay topics only; unset, they follow WithPartitions
kafkadriver.WithReplicationFactor(3)
kafkadriver.WithRetention(7 * 24 * time.Hour)
kafkadriver.WithFetchMaxWait(500 * time.Millisecond)
kafkadriver.WithFetchMinBytes(1)
kafkadriver.WithFetchMaxPartitionBytes(4 * 1024 * 1024)
kafkadriver.WithMaxBufferedRecords(1_000)
kafkadriver.WithDelayBatchSize(200)
```

Kafka preserves source ordering only within one physical topic partition.
Retries and delayed transfers use separate topics and may reorder relative to
later source records.

**Partition counts per topic.** Each task or event owns several topics, and
`WithPartitions` is per task or event, not shared. One declaration creates:

| Topic | Partitions |
| --- | --- |
| main | `WithPartitions` (default 1) |
| subscriber retry (`.retry-ready`, events) | `WithPartitions`: it feeds back into the main flow |
| DLQ, three delay tiers, three targeted delay tiers (events) | `WithAuxPartitions`; unset, `WithPartitions` |
| DLQ admin lock, event layout, subscriber marker | always 1 |

A task with `WithPartitions(64)` and nothing else therefore creates 64 × 5 = 320
partitions (main, DLQ and three delay tiers). The DLQ and the delay tiers carry
a small share of the traffic, so `WithAuxPartitions(1)` or `(2)` avoids most of
that. Kafka cannot reduce a partition count and a topology whose topics
disagree with the declaration fails at startup, so set both options at the
first declaration; an existing topology created without `WithAuxPartitions`
keeps every topic at the main count and must keep declaring it that way.

`ExpandPartitions` raises the main and subscriber retry topics, and the DLQ and
delay topics too unless `WithAuxPartitions` is set; with it, use
`ExpandAuxPartitions` for those.

## Configuration

Start from `DefaultConfig()` and override measured workload requirements:

| Field | Default | Meaning |
| --- | ---: | --- |
| `Namespace` | `eventbus` | Isolates broker resources between applications or environments. |
| `Driver` | empty | Registry driver name; unnecessary with `WithTransport`. |
| `ProcessTimeout` | `30s` | Handler execution deadline after admission waits complete. An interrupted handler must return `ctx.Err()`; `nil` after the deadline is retried as a timeout (`handler_returned_after_deadline`), while `Skip`/`Permanent`/`RetryAfter` are honored. |
| `Concurrency` | `10` | Fixed worker count per local task or subscriber. |
| `Prefetch` | `20` | Deliveries buffered per local task or subscriber, excluding running handlers. |
| `MaxAttempts` | `5` | Total handler executions, including the first attempt. |
| `MaxPayloadBytes` | `1 MiB` | Limit for the complete serialized EventBus envelope. |
| `MaxTopologies` | `0` | Optional startup declaration bound; zero is unlimited. |
| `MaxSubscribers` | `0` | Optional startup subscriber bound; zero is unlimited. |
| `MaxInflightBytes` | `0` | Optional startup memory bound: the sum over every consumer of `(Concurrency + Prefetch) × MaxPayloadBytes` (per-topology overrides apply; topologies without a handler are not counted). `Start` fails with `ErrInvalidConfig` and lists the largest consumers when the plan exceeds it. A plan check on limits, not a runtime meter; zero is unlimited. |
| `RetryPolicy` | exponential | Backoff from `1s`, factor `2`, capped at `1h`, with jitter. |
| `Logger` | no-op | Operational logger. |
| `Metrics` | no-op | Metrics hooks. |
| `Tracer` | no-op | Tracing and propagation hooks. |
| `Reconnect` | `100ms`, `30s`, factor `2`, jitter on | Backoff between consumer sessions. `Max >= Initial`, `Factor >= 1`; `DisableJitter` turns the spread off. |
| `SettleTimeout` | `5s` | Bound on one ack/retry/dead-letter attempt. |
| `HeartbeatTimeout` | `5s` | Bound on one lease heartbeat (also capped by the heartbeat interval). |
| `HandlerAbandonGrace` | `10s` | Extra time after `ProcessTimeout` before a handler that has not returned is **abandoned**: the worker slot is released, the heartbeat ends and the delivery is settled as a timeout (retry, then DLQ at `MaxAttempts`). The goroutine keeps running, its concurrency key stays held until it exits, and its late result is discarded. Zero uses the default. See [Abandoned handlers](#abandoned-handlers). |
| `MaxAbandonedHandlers` | `8` | Abandoned handler goroutines per consumer that mark the bus **degraded** (`Ping` returns `ErrBusDegraded`). Zero uses the default. |
| `PanicStormCooldown` | `0` | Sleep before a consumer that hit the panic-storm limit (5 consecutive infrastructure panics) restarts itself. Zero keeps the consumer in `stopped_panic_storm` until `RestartConsumer`. |
| `CloseTimeout` | `5s` | Transport close after a forced shutdown. |
| `PublishTimeout` | `0` | Bound on one publish and its dedupe reservation; zero adds none. The core never retries a publish: retry belongs to the outbox (`db/messaging`) or the application, and a retry should carry `WithDedupeKey`. |
| `DedupeTTL` | `24h` | Reservation lifetime when a publish has no `WithDedupeTTL`. |
| `DedupeCleanupTimeout` | `5s` | Dedupe confirm/abort after a publish, detached from the caller's cancellation. |
| `Profile` | empty | `"production"` enforces the [production profile](#production-profile). |
| `ProfileExceptions` | none | Deliberately accepted profile violations: code → mandatory reason. |
| `AdminHook` | nil | Authorizes DLQ requeue/purge, `ResetDegraded`, `Pause`/`Resume`/`DrainTopology` and `RestartConsumer`; error or panic denies. See [Authorization and audit](#authorization-and-audit). |
| `DLQErrorDetail` | `""` (off) | `"redacted"` stores the `Redactor` text on dead letters; see [DLQ error detail](#dlq-error-detail). |
| `Redactor` | nil | `func(error) string`, required for `"redacted"`. The only control over what is stored. |

New code should explicitly declare topologies and use `MaxAttempts`
terminology.

Capacity per local consumer session is approximately:

```text
running handlers = Concurrency
queued deliveries = Prefetch
broker in-flight bound ~= Concurrency + Prefetch
```

Transport libraries may have additional byte-level buffers. Size all limits
from payload distribution, handler latency, broker round trips, outage backlog,
and available memory rather than using defaults as production capacity claims.

## Production Profile

Set `Config.Profile = eventbus.ProfileProduction` to turn the checklist below
into a gate. A violation fails `Open` (Config rules) or `Start` (topology and
driver rules, before anything is provisioned). The error lists **every**
violation at once as `[code] subject: message`.

| Code | Requirement | Default today |
| --- | --- | --- |
| `namespace_default` | `Namespace` is not `eventbus` | `eventbus` |
| `logger_noop`, `metrics_noop` | real `Logger` and `Metrics` | no-op |
| `max_topologies`, `max_subscribers`, `max_inflight_bytes` | all `> 0` | `0` (unlimited) |
| `shutdown_timeout` | `ShutdownTimeout > 0` | `0` (Stop waits on the caller's context only) |
| `settle_retries` | `SettleRetries >= 1` | `0` |
| `timing` | driver timing findings (lease vs heartbeat+settle, Kafka vs rebalance) are clean; outside the profile they are only logged | warn |
| `legacy_resource_names` | no `WithLegacyResourceNames()` | v2 names |
| `kafka.replication_factor` | `WithReplicationFactor >= 3` | `1` |
| `kafka.partitions` | `WithPartitions` set explicitly | `1` |
| `kafka.min_insync_replicas` | `min.insync.replicas` in `WithTopicConfigs` (**warning only**) | unset |
| `nats.replicas` | `WithReplicas >= 3` | `1` |
| `nats.maxage` | `WithMaxAge > 0` | unlimited |
| `redis.max_ready_entries`, `redis.max_dlq_entries` | set explicitly | 1M / 50k |
| `redis.batch_size` | **warning only**, per local consumer: `WithBatchSize` is unset and `Concurrency + Prefetch >= 4`; a value set explicitly (even `1`) is a decision and is not flagged | unset (reads 1 message per round trip) |
| `memory.not_durable` | the memory driver is rejected | n/a |
| `redis.insecure_transport`, `kafka.insecure_transport` | encrypted connection unless the broker is on loopback; see [Connection security](#connection-security-by-driver) | plaintext allowed |
| `redis.tls_verify_disabled`, `kafka.tls_verify_disabled` | TLS verification stays on | caller's choice |
| `redis.no_auth`, `kafka.no_auth`, `*.connection_unverified` | **warnings only**: credentials for a remote broker; NATS and opaque clients cannot be checked | none |

`RetryPolicy.Validate()` is **not** profile-gated: `Config.Validate` always
rejects an invalid exponential or constant backoff.

A violation can be accepted on purpose, for example a single-broker staging
environment:

```go
cfg.ProfileExceptions = map[string]string{
    "kafka.replication_factor": "single-broker staging",
}
```

The reason is mandatory and is logged at Warn on every `Start`. The profile
checks configuration, not the servers. Redis still needs `appendonly yes`, and
after an asynchronous failover Redis can lose messages the client already saw
acknowledged (measured numbers in [Redis durability and
failover](#redis-durability-and-failover)); Kafka and NATS need a healthy
replicated cluster.

A **warning** finding never fails `Start`; it is logged at `Warn` on every start.
Once you have decided, add its code to `ProfileExceptions` with the reason: the
warning is then logged once at `Info` ("production profile warning accepted")
instead of warning every time.

## Topology Options

Portable options can be set on a task, event, or allowed subscriber override:

| Option | Scope | Behavior |
| --- | --- | --- |
| `WithConcurrency(n)` | local runtime | Overrides worker count. |
| `WithPrefetch(n)` | local runtime | Overrides bounded intake queue size. |
| `WithMaxAttempts(n)` | envelope/runtime | Overrides total handler attempts. |
| `WithMaxPayloadBytes(n)` | publication/runtime | Overrides complete envelope limit. |
| `WithRateLimit(rate, burst)` | local runtime | Token bucket for handler starts in this process. |
| `WithConcurrencyKeyLimit(n)` | local runtime | Limits simultaneous handlers sharing a nonempty concurrency key. |
| `WithProcessTimeout(d)` | local runtime | Overrides `Config.ProcessTimeout` for this task or subscriber. |
| `WithDelayDisabled()` | provisioning/publication | Declares an immediate-only topology and omits delay infrastructure where supported. |
| `WithSubscriberGroups(...)` | provisioning (event only) | Provisions the listed groups at `Start` even without a local handler. Declaration only; `Subscribe` rejects it. |

**Limits are per process.** `WithRateLimit`, `WithConcurrencyKeyLimit`,
`WithOrderingKeyConcurrency`, `WithConcurrency` and `WithPrefetch` are enforced
by a token bucket, a semaphore or a worker pool inside each process. With N
instances the effective limit is **N times** the configured value (a rate of
10/s on 4 instances admits up to 40/s). For a global limit, divide the value by
the instance count (it drifts when instances scale), or enforce it in another
layer such as the `ratelimit` package. Admission is also local: two instances
can run handlers for the same concurrency key at once.

Provisioning options belong on `DeclareTask` or `DeclareEvent`. Subscriber
options are intentionally restricted to runtime fetch, admission, retry, and
payload controls; a subscriber cannot silently change topology identity or
broker resource layout.

Core (`eventbus.*`) options are described once, in the `coreOptions` table in
`validation.go`: the value check and whether a subscriber may override the
option. Add a new core option there and a row to `coreOptionSamples` in
`option_registry_test.go`; `TestEveryCoreOptionIsCovered` fails if either is
missing. The driver options a subscriber may override are listed in
`driverSubscriberOptions` next to it.

Declaring the same task or event again is a no-op when the options are equal and
`ErrConflictingDeclaration` otherwise. Equality treats a nil and an empty map or
slice as the same and ignores slice order only where the option normalises it
(`WithSubscriberGroups`). An option holding a function value never compares
equal, so redeclaring with one is a conflict; declare such a topology once.

## Typed Handlers And Middleware

Use `Handle[T]` to decode JSON into a strongly typed payload:

```go
handler := eventbus.Handle(func(ctx context.Context, job eventbus.Job, payload OrderCreated) error {
    if err := payload.Validate(); err != nil {
        return eventbus.MarkPermanent(err)
    }
    return applyOrder(ctx, job.ID(), payload)
}, auditMiddleware)
```

Middleware wraps in declaration order. The engine already recovers panics, so
`Recoverer` is mainly useful when invoking a handler outside the engine.

The engine already enforces per-topology timeouts (`WithProcessTimeout`), logs
handler errors and emits metrics and outcomes, so there is no Timeout, Logging
or Metrics middleware. `eventbus/middleware` holds only `Idempotency`.

### Idempotency middleware

`middleware.Idempotency(store, opts...)` runs the effect at most once per job. It
claims `scope + type + job ID` in an `IdempotencyStore` (`Begin`, `Complete`,
`Abort`) before calling the next handler:

| Store answer / handler result | Result |
| --- | --- |
| `Begin` = `Fresh` | run the handler |
| `Begin` = `Done` | skip: `MarkSkip`, acked, outcome `skip` |
| `Begin` = `InProgress` | `ErrInProgress`: retried under the RetryPolicy, uses one attempt |
| `Begin` error or unknown state | `ErrStoreFailed`: handler **not** run, retried |
| handler `nil` or `SkipError` | `Complete`; if `Complete` fails, `ErrStoreFailed` (retried, never acked) |
| handler error (incl. `PermanentError`, `RetryAfter`) or panic | `Abort`, so a retry or a DLQ redrive runs the handler again |

```go
h := eventbus.Handle(applyOrder, middleware.Idempotency(store, middleware.WithScope("billing")))
```

- Use `WithScope` per subscriber group when groups share a store: every group of
  an event gets the same job ID, so without scopes the first group suppresses the
  rest.
- The key is the **job ID**. A producer retry that does not set `WithMessageID` or
  `WithDedupeKey` gets a new ID and is not recognised as a duplicate.
- `Begin` must be an atomic claim, and the store should expire an `InProgress`
  claim after a lease longer than `ProcessTimeout`. `Complete`/`Abort` can be
  lost if the process is killed or a handler is abandoned after a timeout; with
  no expiry that key stays `InProgress` and its message retries until it
  dead-letters.
- `Complete` and `Abort` use a context detached from the handler's, bounded to a
  fixed 5s (not configurable), so a timed-out handler still releases its
  claim.
- This is claim-then-run, not a transaction: a crash after the effect but before
  `Complete` can repeat the effect once the claim expires. When the effect is a
  database write use `db/messaging/consumer/eventbus.WrapInbox`, which commits the
  receipt in the same transaction. No store implementation ships here.

`Job` exposes:

- `ID()` for stable logical identity.
- `Type()` and `Kind()` for route metadata.
- `Attempt()` and `MaxAttempts()` for retry-aware behavior.
- `DeliveryAttempt()` for how many times the broker delivered this message,
  including the current one. `Attempt()` is the logical counter that only a
  handler failure advances; `DeliveryAttempt()` also rises on a redelivery after
  a crash, lost lease or rebalance. The engine raises the effective `Attempt()` to
  the delivery count so poison messages still stop. The value is what the driver
  reports and is not clamped, and **it is not the same measurement on every
  driver** (read from the code, not measured on live brokers):

  | Driver | `DeliveryAttempt()` is |
  | --- | --- |
  | Redis | the Streams pending-entry `RetryCount`: broker deliveries of that stream entry |
  | NATS | JetStream `NumDelivered` (1 if the metadata is unavailable) |
  | Memory | how many times that in-process queue entry was handed out |
  | Kafka | **not a broker count**: the envelope's `Attempt` (plus 1 for a v2 envelope, at least 1); Kafka has no per-record delivery counter, so a redelivery after a crash does not raise it |

  Treat it as a diagnostic, and do not compare it across drivers.
- `CreatedAt()` is when the message was first published and survives retries; it
  is the zero time for a legacy v2 envelope. `RunAt()` is when this attempt was
  scheduled (`WithDelay`/`WithRunAt` on the first attempt, the retry time later)
  and is the zero time for a message that was due immediately.
- `Decode(&value)` for manual payload decoding.
- `Header(key)` for one header; `Headers()` returns a copy of all of them (nil
  when there are none), so editing it does not change the job.

All of these are read-only. `eventbus.Job` has no public constructor, so unit
tests drive handlers through `eventbustest` or a real bus rather than building a
`Job` by hand.

The handler context carries the processing deadline and tracing context.
Handlers must pass it to database, HTTP, RPC, and other blocking calls. Go
cannot forcibly terminate a handler that ignores cancellation.

### Binary and encrypted payloads

The envelope and the `payload` field are always JSON. To send protobuf,
MessagePack, `encoding/gob` or an encrypted blob, give the payload type its own
`MarshalJSON` and `UnmarshalJSON` that wrap the bytes. A `[]byte` is a base64
string in JSON, so the envelope, every driver, the DLQ and
`db/messaging/consumer/eventbus.WrapInbox` need no change. There is no
`PayloadCodec` option on purpose (see below).

```go
// Binary carries any T through the payload as base64 of a non-JSON encoding.
type Binary[T any] struct{ Value T }

func (b Binary[T]) MarshalJSON() ([]byte, error) {
    var buf bytes.Buffer
    if err := gob.NewEncoder(&buf).Encode(b.Value); err != nil { return nil, err }
    return json.Marshal(buf.Bytes()) // []byte -> base64 JSON string
}

func (b *Binary[T]) UnmarshalJSON(data []byte) error {
    var raw []byte
    if err := json.Unmarshal(data, &raw); err != nil { return err }
    return gob.NewDecoder(bytes.NewReader(raw)).Decode(&b.Value)
}

_ = bus.Enqueue(ctx, "invoices", Binary[Invoice]{Value: inv})
_ = bus.HandleTask("invoices", eventbus.Handle(func(ctx context.Context, job eventbus.Job, p Binary[Invoice]) error {
    return apply(ctx, p.Value)
}))
```

A runnable, tested version is in `payload_codec_example_test.go`
(`TestBinaryPayloadRoundTrip`). It keeps an `int64` above 2^53 exact; the
codec must not route numbers through `float64` (a gob/JSON hop through
`map[string]any` does, and the test fails if it happens).

- **Size.** Base64 makes binary payloads about 1.33 times larger (measured:
  100,000 raw bytes became 133,338 JSON bytes). `MaxPayloadBytes` and the
  in-flight budget (`Config.MaxInflightBytes`) count the whole serialized
  envelope, so size limits against the encoded form. A test pins the factor.
- **A payload that cannot decode never succeeds on retry.** `Handle[T]` returns
  a plain `decode payload: ...` error, which the engine **retries until
  `MaxAttempts`** and then dead-letters. For a codec that can fail (tampered
  ciphertext, wrong key, a different codec) decode inside the handler and return
  `eventbus.MarkPermanent(err)` so it goes to the DLQ at once; both behaviors are
  tested.
- **Encryption.** Use an authenticated cipher (`utils/crypt` has AES-GCM and
  ChaCha20) and bind `Job.Type()` as the additional data so a ciphertext cannot be
  replayed on another topology. The payload sits in the broker, the DLQ and retry
  copies, so see "Sensitive payloads" for what else holds it. Key management is
  the application's.
- **No content type on the wire.** Nothing tells a consumer which codec a message
  used. Keep one payload type per topology, and change a codec by declaring a new
  topology (a new name), not by switching mid-stream: an old consumer given a
  payload from a different codec fails to decode, and without `MarkPermanent`
  that is retried to exhaustion.
- **Not supported:** a `PayloadCodec` in `Config`, a `content_type` envelope
  field, or non-JSON envelopes. An envelope field that older consumers do not
  know is ignored by them, not rejected, and bumping the envelope version sends
  old consumers' messages to the DLQ (measured: an unknown `content_type` in a
  `v:3` envelope is ignored and the handler runs on a payload it cannot read; a
  `v:4` envelope is dead-lettered with `decode_error`). Either needs a rollout
  plan, so it is deferred until a real need exists.

## Handler Outcomes

Handlers return ordinary errors:

| Handler result | Settlement |
| --- | --- |
| `nil` | ACK |
| `MarkSkip(reason)` | ACK, intentionally skipped |
| ordinary non-nil error | Retry, unless attempts are exhausted |
| `MarkRetryAfter(err, delay)` | Retry after the requested normalized delay |
| `MarkPermanent(err)` | Immediate DLQ |
| panic | Recovered and treated as retryable |
| processing deadline | Retryable timeout |
| invalid or oversized envelope | DLQ before user handler execution |

`MaxAttempts` counts total handler executions, not retries. With
`MaxAttempts = 3`, the handler can execute at attempts 1, 2, and 3; failure on
attempt 3 goes to DLQ without a fourth execution.

Retry delays are normalized to the range from immediate retry through 30 days.
A panicking custom retry policy is isolated and becomes an immediate retry with
a fixed error classification.

### Sessions, settlement and leases

- Consumer sessions reconnect with bounded exponential backoff (`Config.Reconnect`),
  including after a session ends with `nil` or a session-local cancellation. A
  replacement session waits for the accepted workers and heartbeats of the old
  one to finish. Intake uses fixed worker pools and bounded queues.
- Settlement succeeds only after the driver confirms its terminal operation, and
  completion metrics are recorded only on success. A failed settlement or an
  unavailable lease ends the session so cleanup can recover unsettled sources
  and intake capacity. The engine does not blindly repeat an uncertain terminal
  operation on the same delivery, because the broker may already have committed
  it; redelivery may repeat application work.
- Redis and NATS renew a per-message lease while a handler runs and cancel the
  handler's context when renewal fails. Rate and concurrency-key waits keep a
  supported lease alive and happen before the handler timeout starts.
- **Kafka has no per-message lease.** Group membership is the only ownership
  signal. If a Kafka consumer is partitioned from the broker for longer than the
  consumer session timeout, the broker reassigns its partitions and another
  member can run the same message while the first handler is still running.
  Handlers must be idempotent and must not assume one execution at a time per
  message.
- Redis retry/DLQ transfers use same-slot atomic Lua. NATS and Kafka confirm the
  destination publication before acknowledging or committing the source;
  interruption between those steps can duplicate a transfer. Broker retention
  and capacity must preserve the source until settlement.

### Abandoned handlers

Go cannot stop a goroutine, so a handler that ignores its context keeps running
after `ProcessTimeout`. Once `HandlerAbandonGrace` has also passed, the engine
stops waiting for it:

- the worker slot is released and the heartbeat ends, so consumption continues;
- the delivery is settled as a timeout (error code `handler_abandoned`): a
  retry, then the DLQ when `MaxAttempts` is reached;
- the handler's own result, if it ever returns, is discarded;
- its concurrency key stays held until it returns, so a retry of the same
  message never runs beside it while other keys keep flowing.

The abandoned handler may still be applying its effect while the message is
retried, so handlers must be idempotent and must pass `ctx` to every blocking
call. On Kafka one delivery per partition is in flight, so each abandoned
handler delays its partition by about `ProcessTimeout + HandlerAbandonGrace`.

When `MaxAbandonedHandlers` goroutines are abandoned on one consumer the bus is
marked degraded. Goroutines are not reclaimed until the handlers return, so the
flag exists to make an orchestrator restart the process. After they have
returned, clear it with
`bus.(interface{ ResetDegraded(context.Context) error }).ResetDegraded(ctx)`;
it is not on the `Bus` interface and goes through `AdminHook`.
`ConsumerStatus.Abandoned` reports the current engine-wide count.

### Panic isolation

Handler and middleware panics are recovered inside the worker, classified as
`ErrHandlerPanic`, and follow the same retry and final-attempt DLQ rules as other
retryable failures. The worker remains available for later deliveries.

Panic boundaries also protect EventBus-owned consumer, heartbeat, settlement,
shutdown, observability, and built-in driver goroutines. Infrastructure panics
never reuse the handler retry classification:

- consumer and worker panics cancel the current session and leave uncertain
  sources unsettled for broker redelivery;
- heartbeat panic cancels processing and the owning consumer session, then
  suppresses settlement;
- failed settlement ends the consumer session so cleanup can recover unsettled
  sources and intake capacity. The terminal operation is not automatically
  repeated on that delivery because the broker outcome may be ambiguous;
- logger, metrics, and tracer panic is isolated from delivery behavior;
- repeated consumer, worker, heartbeat, or settlement panics stop the affected
  consumer and make `Ping` return an error matching `ErrBusDegraded`;
- synchronous transport panics return an error matching `ErrRecoveredPanic`.

Recovered diagnostics contain fixed classifications and bounded source
locations. Panic values, payloads, headers, and raw handler errors are not
stored. Goroutines owned internally by third-party broker clients remain outside
EventBus recovery boundaries.

## Scheduling

Schedule a task or event with one of:

```go
eventbus.WithDelay(30 * time.Second)
eventbus.WithRunAt(time.Now().Add(30 * time.Second))
```

Do not set both options on one publication. Durable drivers persist scheduled
work before returning success. Delivery is not earlier than the requested time,
subject to the driver's precision; later delivery is allowed during backlog or
outage.

| Driver | Reported precision | Scheduler model |
| --- | ---: | --- |
| Memory | `1ms` | One bounded process-local heap scheduler |
| Redis | `1s` | Bounded per-topology ZSET scheduler |
| NATS | `1s` | Bounded per-topology durable KV scheduler |
| Kafka | `5s` | Three durable per-topology delay tiers (`5s`, `1m`, `5m`) |

Use `WithDelayDisabled` for topologies that will never publish or retry into the
future. Future publication and delayed retry are then rejected before broker
I/O.

## Publication Identity And Deduplication

Use result-returning publication methods when callers need stable reconciliation:

```go
result, err := bus.EnqueueWithResult(ctx, "payment.capture", payload,
    eventbus.WithMessageID(commandID),
    eventbus.WithDedupeKey(commandID),
    eventbus.WithDedupeTTL(24*time.Hour),
)
if err != nil {
    return err
}
if result.Duplicate {
    // result.ID is the original confirmed publication ID on built-in
    // dedupe-capable drivers.
}
```

`WithMessageID` sets logical identity but is not duplicate suppression by
itself. Combine it with `WithDedupeKey` when retrying the same business
publication.

Dedupe scope is namespace, topology kind, topology name, and dedupe key. Memory,
Redis, and NATS expose confirmed dedupe. Kafka does not. Requesting dedupe on an
unsupported transport returns `ErrDedupeUnavailable`. An unconfirmed or
cleanup-ambiguous reservation returns `ErrDedupeAmbiguous`; never treat it as a
successful duplicate.

The default dedupe TTL is 24 hours when a key is supplied without an explicit
TTL.

## Ordering And Concurrency Keys

The APIs deliberately separate broker ordering from process-local admission:

```go
eventbus.WithBrokerOrderingKey("account:123")
eventbus.WithConcurrencyKey("account:123")
```

- `WithBrokerOrderingKey` requires a driver that advertises broker ordering.
  Kafka supports partition-scoped ordering; Memory, Redis, and NATS reject it.
- `WithConcurrencyKey` works in the core and is enforced only inside one local
  task or subscriber session when `WithConcurrencyKeyLimit` is configured.
- `WithOrderingKey` is a compatibility helper that sets both keys.

Broker ordering does not provide exactly-once side effects. Kafka retry and
delay topics are separate physical logs, so retries may reorder relative to
later source records.

### Ordering and retries

Order is kept only while no message of the key is retried. A retry settles by
publishing a new envelope with `Attempt+1` through the delay path and then
acking the source, so it re-enters behind every message already queued. This
holds on all four drivers (contract tests
`retry_lets_later_same_key_message_overtake` and
`max_attempts_one_keeps_same_key_order`, run against Memory, Redis, NATS and
Kafka):

- Message 1 fails, message 2 (same key) was published after it: message 2's
  first attempt runs before message 1's second attempt, even with
  `WithConcurrency(1)` and `WithConcurrencyKeyLimit(1)`. Those options bound
  simultaneous handlers; they do not hold the key back after a failure.
- The same applies to `RetryAfter`, handler timeouts, panics and any other
  retried outcome.
- For a flow that needs strict order, use `WithMaxAttempts(1)`: a failure goes
  straight to the DLQ (`max_attempts_exceeded`) and later messages of the key
  are not overtaken by a retry.
- Blocking a key after a failure is not implemented. It would need a new
  `transport.Decision` and so a contract change; it needs its own RFC.

### Hot keys and worker starvation

`WithConcurrencyKeyLimit(n)` is enforced by the worker itself: a worker that
takes a delivery whose key already has `n` handlers waits for that key **while
keeping its worker slot** (and, on lease drivers, its lease alive). A hot key
therefore occupies up to `WithConcurrency` workers, and messages of other keys
queued behind it wait for those workers even though nothing is wrong with them.

Measured on the Memory driver (8 workers, prefetch 16, key limit 1, 40 messages
of the hot key at 50 ms each, then 40 other-key messages at 1 ms each; two runs
agreed within 1%):

| Case | Other-key latency p50 / p99 | Handlers running at once |
| --- | --- | --- |
| No key limit | 258 ms / 262 ms | 8 |
| Hot key, limit 1 | **1.69 s** / 1.71 s | 2 |
| Same, `WithPrefetch(100)` | 1.69 s / 1.71 s | 2 |
| Hot key 200 messages instead of 40 | **9.76 s** / 9.78 s | 2 |
| Hot key only 8 messages (not more than the workers) | 74 ms / 96 ms | 2 |
| Hot key limit 1 on a **separate task** (2 workers) | **4 ms** / 6 ms | other task unaffected |

Latency grows with the length of the hot backlog, and a larger `Prefetch` does
not help: the wait is for workers, not for queue space. It does not occur while
the hot key has no more waiting deliveries than there are spare workers.

The same workload on real brokers (Redis 8.12.0 single node, NATS 2.11.17
JetStream in Docker; one run each, other-key latency p50 / p99):

| Case | Memory | Redis | NATS |
| --- | --- | --- | --- |
| No key limit | 258 / 262 ms | 263 / 268 ms | 257 / 258 ms |
| Hot key, limit 1 | 1.69 s / 1.71 s | 1.71 s / 1.73 s | 1.72 s / 1.74 s |
| Same, `WithPrefetch(100)` | 1.69 s / 1.71 s | 1.70 s / 1.72 s | 1.68 s / 1.70 s |
| Hot key 200 messages | 9.76 s / 9.78 s | 9.81 s / 9.83 s | 9.76 s / 9.78 s |
| Hot key 8 messages | 74 / 96 ms | 88 / 108 ms | 81 / 100 ms |
| Hot key on a separate task | 4 / 6 ms | 4 / 5 ms | 2 / 3 ms |

Redis and NATS match Memory within about 15%, so the effect belongs to the
engine, not to a driver.

**Kafka behaves differently.** The driver hands out one record per partition at
a time and the next only after the previous one settles, so at most one handler
per partition runs, whatever `WithConcurrency` and the key limit say (measured
on Apache Kafka 3.9.1, one broker):

- With **one partition**, the baseline without any key limit already takes
  2.17 s for the other keys (never more than 1 handler running), and a key
  limit changes nothing (2.16 s). Starvation comes from the partition, not
  from the key wait; the hot key on a separate task still helps (34 / 72 ms).
- With **eight partitions** and the key as the broker ordering key, most other
  keys finish in about 100 ms, but those that hash to the hot key's partition
  wait for its whole backlog (p99 2.1 s for 40 hot messages, 10.4 s for 200),
  again with or without a key limit.

On Kafka, spread hot keys over partitions (or move them to a separate task, as
above) rather than tuning `WithConcurrency`.

What to do today:

- Watch `eventbus.key_wait.duration` (`ObserveKeyWait`, panel in
  `dashboards/grafana-eventbus.json`). A rising p95 with idle handlers is this
  effect.
- Isolate a known hot key: declare a separate task for it with its own small
  `WithConcurrency` and `WithConcurrencyKeyLimit`, and route those messages to
  that task. Its workers absorb the wait; other tasks are not affected.
- Raise `WithConcurrency` above the expected number of simultaneously hot keys
  times the key limit.

Not implemented: giving the worker back while it waits (a per-key lane in front
of the workers) or returning the delivery to the broker after a bounded wait.
The second needs a "defer without counting an attempt" `transport.Decision`,
which is a driver contract change and needs its own RFC. The behavior is pinned
by `TestHotKeyHoldsWorkersWhileColdKeyWaits`; a fix must change that test on
purpose.

## Batch Publication

`EnqueueBatch` and `EnqueueBatchWithResult` accept at most 1,000 tasks:

```go
result, err := bus.EnqueueBatchWithResult(ctx, "search.index", []eventbus.BatchJob{
    {Payload: first, Options: []eventbus.JobOption{eventbus.WithDedupeKey("first")}},
    {Payload: second, Options: []eventbus.JobOption{eventbus.WithDedupeKey("second")}},
})
```

Batch publication is ordered, bounded, and intentionally non-atomic. On error:

- earlier items may already be durable;
- `result.Results` contains the accepted prefix;
- `BatchError.Index` identifies the first failed item;
- later items are not attempted.

Retry the failed suffix with stable message IDs and dedupe keys when duplicate
publication is unacceptable.

## Lifecycle And Shutdown

The lifecycle is:

```text
new -> starting -> running -> stopping -> stopped
```

`Start`:

- validates optional topology/subscriber planning limits;
- provisions every declared topology;
- provisions durable consumer identities where supported;
- starts fixed worker pools only for locally attached handlers/subscribers;
- can be retried after provisioning failure;
- returns `ErrAlreadyStarted` during startup or after successful start;
- returns `ErrBusClosed` after shutdown begins.

The context passed to `Start` bounds startup and provisioning only. Runtime
consumer sessions use bus-owned contexts.

`Drain`, `Stop`, and `Close` share one terminal shutdown path:

1. Stop local intake and consumer reconnect loops.
2. Let accepted deliveries finish handling and settlement.
3. If the first shutdown deadline expires, cancel workers and leave unfinished
   durable sources unsettled for redelivery.
4. Stop transport-owned schedulers and close the transport.

The first shutdown caller establishes the cleanup deadline. Concurrent later
callers share the same cleanup but can bound their own wait. `Close` also
releases a producer-only or never-started transport.

Recommended shutdown:

```go
ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
defer cancel()

if err := bus.Drain(ctx); err != nil {
    return err
}
return brokerClient.Close()
```

When the application uses `foundation.App`, register EventBus startup in a short
`foundation.Component.Start` callback; blocking servers and workers belong in
`Component.Run` or adapters. Do not combine it with independent signal handlers.

## Pause, Drain, And Resume

Operational controls affect local consumers only:

```go
if err := bus.Pause(ctx, "invoice.generate"); err != nil {
    return err
}
if err := bus.DrainTopology(ctx, "invoice.generate"); err != nil {
    return err
}
if err := bus.Resume(ctx, "invoice.generate"); err != nil {
    return err
}
```

- `Pause` stops new local intake; accepted deliveries continue settling.
- `DrainTopology` pauses and waits for accepted local work to finish.
- `Resume` starts fresh local consumer sessions.
- For an event, the operation applies to every local subscriber group for that
  event.
- Producers, other application instances, and broker-wide intake continue.

Pause every affected instance or use broker-native controls when a global stop
is required.

## Statistics And DLQ Administration

Administration is exposed through `Bus` without retaining a concrete driver:

```go
taskStats, err := bus.TopologyStats(ctx, eventbus.TaskRef("invoice.generate"))
eventStats, err := bus.TopologyStats(ctx, eventbus.EventRef("order.created"))
auditStats, err := bus.SubscriberStats(ctx, "order.created", "audit")

page, err := bus.ListDeadLetters(ctx, eventbus.TaskRef("invoice.generate"), "", 100)
count, err := bus.CountDeadLetters(ctx, eventbus.TaskRef("invoice.generate"))
err = bus.RequeueDeadLetters(ctx, eventbus.TaskRef("invoice.generate"), []string{page.Records[0].ID})
// Preferred: refuses to purge unless the count is the one the operator saw.
err = eventbus.PurgeDeadLettersConfirmedOf(bus, ctx, eventbus.TaskRef("invoice.generate"),
    eventbus.PurgeOptions{ConfirmCount: count})
// Deprecated: purges whatever is there.
err = bus.PurgeDeadLetters(ctx, eventbus.TaskRef("invoice.generate"))
```

`PurgeDeadLettersConfirmed` compares the count and then purges; the two steps
are not atomic, so records that arrive in between are purged as well. The
check guards against a stale or mistaken target, not against concurrent
writers. A mismatch returns `ErrPurgeCountMismatch` and deletes nothing.

### DLQ error detail

By default a dead letter records only fixed codes: `Reason` and `LastError`
(for example `max_attempts_exceeded` and `handler_error`). That tells an
operator *what class* of failure it was, not *why*. `Config.DLQErrorDetail`
lets the application add a short description:

```go
cfg := eventbus.DefaultConfig()
cfg.DLQErrorDetail = eventbus.DLQErrorDetailRedacted
cfg.Redactor = func(err error) string {
    var gw *GatewayError
    switch {
    case errors.As(err, &gw):
        return fmt.Sprintf("gateway returned status %d", gw.Status) // a number, not the response body
    case errors.Is(err, context.DeadlineExceeded):
        return "upstream timeout"
    default:
        return "unclassified failure"
    }
}
```

`DeadLetter.Detail` then carries that text (empty when the feature is off or the
Redactor returned nothing).

| Setting | Meaning |
| --- | --- |
| `DLQErrorDetail` `""` / `"off"` | Default. No detail is stored and `Redactor` is never called. |
| `DLQErrorDetail` `"redacted"` | Store `Redactor`'s text. `Config.Validate` (and so `Open`) fails with `ErrInvalidConfig` without a `Redactor`. |

What EventBus guarantees, and what it cannot:

- **The Redactor is the only control over the content.** EventBus never renders
  the error itself. Returning `err.Error()` of an error that can carry a
  payload, a credential or personal data **will** store it in the broker. Return
  a classification, a status code, or a fixed phrase; treat the error as
  untrusted input.
- **EventBus bounds the form, not the meaning.** The text is cut to 512 bytes on a
  rune boundary, invalid UTF-8 and control characters (including newlines) are
  removed, and surrounding space is trimmed. This happens in the engine, again
  when a driver writes the record, and again when it is read, so a record
  written by something else cannot smuggle control characters into an operator
  console. It cannot judge what the words say.
- **A panic or an empty result stores no detail** for that record; the record is
  still dead-lettered and an `Error` line with the fixed code
  `redactor_panic` is logged (never the panic value).
- **Which errors are described:** errors a handler returned that end in the DLQ,
  including `MarkPermanent`. Rejections before the handler (oversize,
  malformed, poison, wrong route) keep the fixed code only, because there is no
  application error to redact.
- **Where it goes:** the dead-letter record only. It is not added to logs, the
  audit line, metrics, or traces, and it does not travel with a message when it
  is requeued or redriven. If the message fails again, the new failure writes
  its own detail.
- **Cost:** the detail adds up to 512 bytes per record and counts toward
  `MaxEncodedDLQRecordBytes` on every driver.

Mixed versions: a record without a detail is stored exactly as before (no extra
field), so nothing changes for deployments that leave this off. Redis, NATS and
Kafka readers from before this feature ignore an unknown `detail` field, so an
older consumer or admin tool can still read a newer record; it just does not see
the text. Memory has no durable format.

### Redriving dead letters

`RedriveDeadLettersOf(bus, ctx, ref, filter, opts)` requeues the oldest dead
letters that match a filter, so an operator does not have to list IDs by hand:

```go
report, err := eventbus.RedriveDeadLettersOf(bus, ctx, eventbus.TaskRef("invoice.generate"),
    eventbus.DLQFilter{Reason: "permanent_error", Before: time.Now().Add(-time.Hour), MaxRecords: 500},
    eventbus.RedriveOptions{DryRun: true}) // look first, then run again without DryRun
```

| `DLQFilter` field | Matches |
| --- | --- |
| `Reason` | `DeadLetter.Reason` exactly |
| `ErrorCode` | `DeadLetter.LastError` (the sanitized error code) exactly |
| `Before`, `After` | `DeadLetter.FailedAt`, strictly earlier / later |
| `MaxRecords` | **required**, 1 to `MaxRedriveRecords` (10,000): the most records one call selects |

Zero fields do not filter. Records are taken oldest first.

How it runs:

1. **Select** (read only): list the DLQ from the oldest record, keep matches,
   stop at `MaxRecords` or after inspecting 100,000 records. `Truncated` is true
   when it stopped early and more records may remain, so loop until it is false
   and `Selected` is 0.
2. **Authorize**: `AdminHook` runs once with `AdminOpRedrive` and `count` = the
   selected number. A dry run, or a selection of zero, only reads and does not
   call the hook or write an audit line.
3. **Requeue** in batches of 100 IDs through the driver's `Requeue`. With
   `RatePerSecond` the batch shrinks to at most that many records and each
   batch waits for the limiter; a context deadline shorter than the wait ends
   the call with `context.DeadlineExceeded`. It stops at the first failing batch.

`RedriveReport`: `Selected` matched, `Requeued` records in batches the driver
accepted, `Skipped` inspected but not matching, `Failed` the size of the batch
that errored (records after it were not attempted), `Truncated` as above.

Limits to know:

- **`Requeued` counts accepted batches.** Drivers report success or failure per
  call, not per ID, so a record another operator requeued a moment earlier is
  counted too. Redis, NATS and Memory treat a missing ID as a no-op.
- **Not atomic across batches.** Redis and Memory apply one batch atomically;
  NATS requeues record by record inside a batch. A failure leaves earlier
  batches requeued; run it again, since requeued records have left the DLQ.
- **Kafka requeues only complete partition prefixes.** A Kafka DLQ is an
  append-only log, so the selection must be every record from the oldest up to
  the newest one chosen, in each partition. A filter that skips an older record
  fails on Kafka with `Failed > 0` and an error naming the missing prefix
  record; nothing is requeued for that batch. Use a filter that matches the
  oldest records (for example `Before`), or the explicit IDs of a whole prefix.
  The rule applies **per partition**, and a dead letter lands in the partition
  of its broker ordering key; unkeyed records are spread over the partitions
  (with two partitions they alternate). On a DLQ with several partitions the
  same filter can therefore be rejected in one run and succeed in another,
  depending on where the records fell; a record that is the oldest of its own
  partition is always eligible. Do not rely on a rejection to protect an older
  record: check the report.
- Selection and requeue are separate phases, so records that arrive between
  them are not redriven and records another operator removed are skipped by the
  driver.
- Use `FailedAt` filters with care across clock skew between producers.

### Authorization and audit

`Config.AdminHook(ctx, op, ref, count)` runs before every privileged action:

| `op` | Action | `count` |
| --- | --- | --- |
| `AdminOpRequeue` | `RequeueDeadLetters` | number of IDs |
| `AdminOpRedrive` | `RedriveDeadLetters` | records selected (not called for a dry run or an empty selection) |
| `AdminOpPurge` | `PurgeDeadLetters`, `PurgeDeadLettersConfirmed` | current DLQ size (`-1` if the transport cannot count) |
| `AdminOpResetDegraded` | `ResetDegraded` | 0 |
| `AdminOpPause`, `AdminOpResume`, `AdminOpDrainTopology` | `Pause`, `Resume`, `DrainTopology` | 0 |
| `AdminOpRestartConsumer` | `RestartConsumer` | 0 |

A returned error or a panic **denies** the action: it does not run and the
caller gets `ErrAdminDenied`. With no hook, everything is allowed. EventBus does not know who the caller is; derive identity from
`ctx`. For `Pause`, `Resume` and `DrainTopology` the caller passes only a name,
so `ref` is resolved from the declared topologies; an undeclared name is
passed as a task ref and, once allowed, fails with `ErrUnknownJobType`. The hook
runs before that lookup, so a denied caller learns nothing about which names
exist.

Every action, allowed or denied, writes one `Info` line through `Config.Logger`:
`op`, topology `kind` and `name`, `count` and `result` (`ok`, `denied`,
`error`). Payloads, dead-letter IDs, and error text are never logged. Read-only
calls (stats, list, count, `Status`, `Ready`) are not hooked. Bypass is possible by calling the
driver directly, so keep the transport handle out of reach of untrusted code.

`TopologyStats` fields are delivery obligations:

| Field | Meaning |
| --- | --- |
| `Pending` | Ready work not yet handed to a consumer. |
| `Delayed` | Scheduled work not yet ready. |
| `InFlight` | Delivered but unsettled work where measurable. |
| `DLQ` | Dead-letter records. |
| `Lag` | `Pending + InFlight`; excludes delayed and DLQ. |

Check `LagKnown` and `OldestAgeKnown`; unknown is not zero. Statistics are
near-point-in-time and differ by broker. Kafka reports all main lag as pending
because committed offsets cannot distinguish fetched from unfetched records.

Use `DeadLetter.ID`, not the application message ID, for requeue. Redis and NATS
support deletion-stable cursor pages. Kafka administration is append-only and
logical: purge advances an administrative cursor rather than deleting physical
log records, and requeue accepts constrained per-partition prefixes.

Unsupported optional operations return an error matching `ErrNotSupported`.

## Observability

Set `Config.Logger`, `Config.Metrics`, and `Config.Tracer` before `Open`.
Implementations are called synchronously from concurrent producers and workers,
so they must be concurrency-safe, bounded, and nonblocking.
EventBus isolates a panic from these hooks, but it cannot prevent a slow or
blocking implementation from reducing producer or worker throughput.

Core metrics hooks report:

- publication success, error, and confirmed duplicate;
- deliveries entering processing;
- handler duration;
- confirmed ACK, retry, and DLQ completion.

The optional `RuntimeMetrics` extension reports panic/timeout failures,
settlement latency and outcome, consume reconnects, intake saturation, sampled
queue age, and explicit stats observations.

### Standard adapters

Two optional subpackages keep the core free of any vendor dependency:

- `eventbus/obs/slog`: `slog.New(*slog.Logger)` returns an `eventbus.Logger`. The
  `*Async` methods log synchronously.
- `eventbus/obs/otel`: `NewMetrics(meterProvider)` implements `Metrics`,
  `LabeledMetrics` and `LabeledRuntimeMetrics`; `NewTracer(tracerProvider)`
  implements `Tracer`, `TraceInjector` and `TraceRecorder`. Pass `nil` for the
  global provider. Install a global `TextMapPropagator` (for example
  `propagation.TraceContext{}`) or spans will not link across processes.

```go
m, _ := obsotel.NewMetrics(nil)
cfg.Metrics, cfg.Tracer, cfg.Logger = m, obsotel.NewTracer(nil), obsslog.New(nil)
bus, _ := eventbus.Open(cfg, eventbus.WithTransport(tr))
reg, _ := m.RegisterBus(bus) // consumer state + abandoned handlers
defer reg.Unregister()       // before bus.Close
```

Labeled series carry `eventbus.kind`, `eventbus.topology` (the name alone) and
`eventbus.group` (subscribers only), so names containing `_` cannot collide. The
four base `Metrics` methods only receive the joined `name_subscriber`, so
`eventbus_publish_total`, `eventbus_delivery_total`, `eventbus_completion_total`
and `eventbus_handler_duration_seconds` keep that joined value in
`eventbus_topology`.

Two things are not automatic. `RegisterBus` is what exports
`eventbus_consumer_state` and `eventbus_consumer_abandoned_handlers`. Topology
gauges (`eventbus_topology_messages`, `eventbus_topology_oldest_age_seconds`:
pending, in-flight, delayed, DLQ, lag) are recorded only when the application
calls `TopologyStats` or `SubscriberStats`, so poll them on a timer if you alert
on them. Lag and oldest age are omitted when the driver cannot measure them.

`dashboards/grafana-eventbus.json` and `dashboards/alerts.yaml` (Prometheus
rules, tested with `promtool test rules dashboards/alerts_test.yaml`) are written
against the default OpenTelemetry-to-Prometheus names; confirm them against your
collector.

Tracing operations are:

```text
eventbus.publish
eventbus.process
eventbus.settle.ack
eventbus.settle.retry
eventbus.settle.dlq
```

Implement `TraceInjector` to inject propagation headers and `TraceRecorder` for
sanitized fixed outcome events. The core does not select an observability vendor
or start a metrics server.

Durable drivers expose payload-free scheduler status through
`transport.SchedulerHealthReader`:

```go
if reader, ok := tr.(transport.SchedulerHealthReader); ok {
    statuses := reader.SchedulerHealth(topology)
    _ = statuses
}
```

## Narrow interfaces and testing

`Bus` is the union of four interfaces with the same method set as before: `Registrar` (declare/handle/subscribe), `Publisher` (`Enqueue*`/`Publish*`), `Lifecycle` (`Start`, `Stop`, `Drain`, `Close`, `Ping`, `Pause`, `Resume`, `DrainTopology`) and `Admin` (stats and DLQ). Accept the narrowest one your code needs, for example `func NewOrders(p eventbus.Publisher)`.

`eventbus/eventbustest` runs the real engine on the memory driver, so retry, dead-lettering and settlement behave as in production, without a broker:

```go
bus := eventbustest.New(t) // closed automatically when the test ends
rec := eventbustest.NewRecorder[Order]()
_ = bus.DeclareTask("orders")
_ = bus.HandleTask("orders", rec.Handler())
eventbustest.Start(t, bus)
_ = bus.Enqueue(ctx, "orders", Order{ID: 7})
got := rec.Wait(t, 1) // fails the test after DefaultTimeout
```

`Recorder.Err` makes every delivery fail so you can exercise retry and DLQ; `AssertNone(t, d)` checks that no new delivery arrives within `d` (a time window, not proof that none ever will). It is process-local and not durable: do not use it to test broker-specific behavior (ordering across partitions, redelivery after a crash, layout markers). Use `contracttest` for that.

## Typed topics

`NewTask[T]` and `NewEvent[T]` bind a topology name, its declaration options and its payload type once, so a wrong name or payload type fails at compile time. They are optional sugar: each method calls the matching `Bus` method and the wire format is unchanged.

```go
var Report = eventbus.NewTask[ReportPayload]("report.generate", eventbus.WithMaxAttempts(3))
var Ready  = eventbus.NewEvent[ReportPayload]("report.ready")

_ = Report.Declare(bus)                                  // Registrar
_ = Report.Handle(bus, func(ctx context.Context, job eventbus.Job, p ReportPayload) error { return nil })
_ = Report.Enqueue(ctx, bus, ReportPayload{ID: 1})       // Publisher; also EnqueueWithResult
_ = Ready.Subscribe(bus, "audit", handler)               // Event: Declare/Subscribe/Publish/PublishWithResult
```

`Task.Handle` accepts middlewares (applied in the order given). `Event.Subscribe` does not; for middleware call `Registrar.Subscribe(name, group, eventbus.Handle(h, mws...))`. `Ref()` returns the `TopologyRef` for admin calls. `eventbus.Publish[T](ctx, publisher, name, payload)` is the event counterpart of `eventbus.Enqueue[T]`. The compiler checks the payload type on the publish side only; the consumer still decodes JSON, so a producer on another version can still send a shape the handler rejects (`MarkPermanent`-style decode errors go to the DLQ).

## Optional Capability Introspection

Built-in buses implement `eventbus.CapabilityProvider` without extending the
`eventbus.Bus` interface. Integrations can inspect transport guarantees before
registering handlers or starting consumers:

```go
if provider, ok := bus.(eventbus.CapabilityProvider); ok {
    capabilities, err := provider.Capabilities()
    if err != nil {
        return err
    }
    _ = capabilities.Dedupe
}
```

Capability reads are guarded against transport panics. Wrappers that expose only
`Bus` may omit this optional interface; publication and processing validation
still enforce the underlying driver's guarantees.

## Driver Capability Matrix

| Capability | Memory | Redis | NATS JetStream | Kafka |
| --- | --- | --- | --- | --- |
| Durable across process restart | No | Deployment-dependent | JetStream storage-dependent | Broker/config-dependent |
| Tasks | Process-local | Yes | Yes | Yes |
| Event subscriber groups | Process-local | Yes | Yes | Yes |
| Delayed delivery | Process-local | Durable | Durable | Durable tiered scheduler |
| Delay precision | `1ms` | `1s` | `1s` | `5s` |
| Confirmed dedupe | Process-local | Yes | Yes | No |
| Broker ordering | No | No | No | Source partition |
| Retry/DLQ settlement | Process-local | Atomic same-slot Lua | Publish before source ACK | Publish before source commit |
| Lease heartbeat | No | Redis ownership renewal | JetStream `InProgress` | Offset/rebalance model |
| DLQ admin | Process-local | Yes, cursor pages | Yes, cursor pages | Yes, logical append-only cursor |
| Statistics | Process-local | Yes | Yes | Yes |
| Pause/resume | Local bus | Local bus | Local bus | Local bus |

No built-in driver claims exactly-once handler side effects. Broker durability
also depends on deployment configuration such as Redis persistence/replication,
JetStream storage/replicas, or Kafka acknowledgements/replication. Memory is not
production-durable. Redis, NATS JetStream, and Kafka implement the documented
durable contract and are available for greenfield deployment, but the library
does not certify an application's broker topology, infrastructure, capacity, or
operational readiness. Validate those conditions before production rollout.

## Resource Naming

Memory, NATS, and Kafka use a versioned injective `eb2` encoding of namespace,
topology kind, and logical name. Consumer groups additionally encode subscriber
identity. This prevents dots, underscores, slashes, Unicode, and words such as
`event` from aliasing another topology.

Redis uses a separate injective, cluster-slot-safe key layout.

## Security And Safety

- Never put credentials, tokens, personal data, or secrets in topology names,
  message headers, payload logs, metric labels, or tracing attributes.
- Headers are persisted and propagated. Use only bounded, synthetic correlation
  values and standard trace propagation fields.
- Validate payload content and authorization inside handlers; JSON decoding is
  not validation.
- Make handler side effects idempotent using a stable business key or message
  ID.
- Keep `MaxPayloadBytes` below the selected broker's record limit. The EventBus
  limit applies to the complete encoded envelope, including metadata and trace
  headers.
- Topology names, IDs, keys, headers, attempts, timestamps, and routes are
  validated before handler invocation.
- Oversized or malformed deliveries go to DLQ with fixed reason codes where
  settlement succeeds.
- Raw handler error text and panic values are not stored in logs, traces, or DLQ
  metadata. Fixed classifications are used instead. The one opt-in exception is
  [DLQ error detail](#dlq-error-detail): text your own `Redactor` returns, stored
  only in the dead-letter record and never in logs, metrics, or traces.
- Panic stack logs contain bounded source locations without argument values.
- Protect DLQ list, requeue, purge, statistics, and broker administration behind
  application authorization.
- Use TLS and broker authentication in production. Plaintext local examples are
  not deployment defaults.

### Connection security by driver

EventBus does not dial the broker: you build the client and pass it in, so
encryption and credentials are configured on that client. The
[production profile](#production-profile) reads them back where the client
allows it.

| Driver | Encrypt | Authenticate | Checked by the profile |
| --- | --- | --- | --- |
| Redis | `redis.Config.TLSConfig` (single, Cluster, Sentinel; keep verification on) | `Username`/`Password` (ACL), `SentinelUsername`/`SentinelPassword` for Sentinel | Yes: reads the go-redis options of Single/Sentinel and Cluster clients |
| NATS | a `tls://` URL in `nats.Config.URLs` | `CredFile` (.creds) or `NKeyFile` | **No**: the driver receives a `JetStreamContext`, which hides the connection. It reports `nats.connection_unverified` (warning) |
| Kafka | `SecurityProtocol` `SSL` or `SASLSSL`, optional `TLSConfig` (default TLS 1.2+) | `SASLMechanism` with username/password or token, or a client certificate (mTLS) | Yes: from the `commonkafka.Config` given to `NewWithConfig`/`NewWithClient` |
| Memory | not applicable | not applicable | rejected as `memory.not_durable` |

Under `Profile = "production"`, `Start` reports for Redis and Kafka (one
check for the whole connection, not per topology):

| Code | Severity | Meaning |
| --- | --- | --- |
| `redis.insecure_transport`, `kafka.insecure_transport` | error | unencrypted connection to an address that is not loopback (or is unknown) |
| `redis.tls_verify_disabled`, `kafka.tls_verify_disabled` | error | TLS with `InsecureSkipVerify` |
| `redis.no_auth`, `kafka.no_auth` | warning | no password, SASL or client certificate for a non-loopback broker |
| `nats.connection_unverified`, `redis.connection_unverified`, `kafka.connection_unverified` | warning | the client type hides its connection settings, so nothing was checked |

Loopback means `localhost`, `127.0.0.0/8`, `::1` or a unix socket. The
messages never include addresses or credentials. Accept a finding on purpose,
for example TLS terminated by a service mesh, with
`Config.ProfileExceptions["redis.insecure_transport"] = "reason"`.

Limits: a Redis Sentinel client does not expose its data-node addresses, so it
is judged by its Sentinel options only; mTLS counts as authentication only when
the `tls.Config` carries `Certificates`; and none of this proves the server
enforces TLS or authentication.

### Sensitive payloads

The payload is stored verbatim as JSON inside the envelope in the broker's
streams, topics and subjects, in retry copies, and in the dead-letter store. It
is readable by anyone who can read those resources and persists until
retention removes it. `eventbus` does not encrypt it. For sensitive data,
encrypt the fields in the application (for example with `utils/crypt`) before
`Enqueue`/`PublishEvent`, or carry only a reference to the data. Headers and
topology names are persisted too, so never put secrets in them.

### Minimum broker permissions

These sets are derived from the commands each driver issues in this repository,
not from a test against a broker with ACLs enabled. Verify them on your
deployment before relying on them. `Start` provisions every declared topology
(create or reconcile streams, topics, consumer groups, key-value buckets), so
the identity that calls `Start` needs the create/update rights below in
addition to its role; `Open` alone provisions nothing.

| Role | Redis (commands on the namespace's keys) | NATS JetStream | Kafka (ACLs) |
| --- | --- | --- | --- |
| Producer only (`Enqueue`/`PublishEvent`) | `XADD`, `ZADD`, `HGET`, `HSET`, `SET`/`SETNX`, `EVALSHA`/`EVAL`, `TYPE`, `EXISTS` | publish to the stream subject; read stream info; key-value get/put/create for dedupe and delay | `Write` and `Describe` on the topics |
| Consumer | producer set plus `XGROUP CREATE`, `XREADGROUP`, `XACK`, `XCLAIM`, `XAUTOCLAIM`, `XPENDING`, `XINFO`, `XRANGE`, `XDEL`, `XTRIM`, `XREAD`, `ZRANGEBYSCORE`, `ZREM`, `ZCARD`, `HINCRBY`, `PEXPIRE`, `DEL` | pull-subscribe and ack on the consumer; create/update consumer; get/delete message; key-value access | `Read` on the topics and consumer groups, plus `Write` for retry and dead-letter topics |
| Provisioning (`Start`) | `XGROUP CREATE ... MKSTREAM`, key writes above | create/update stream, consumer and key-value bucket | `Create`, `Describe`, `Alter`, `DescribeConfigs`, `AlterConfigs` on the topics |
| Admin: DLQ list, requeue, purge, stats | consumer set plus `XRANGE`, `XLEN`, `DEL` (`Purge` deletes the DLQ stream key), `HSCAN` | stream info, get message, `PurgeStream`, delete message, consumer info | `Read`, `Describe` and offset commit on the DLQ topic's cursor group (Kafka `Purge` moves a logical cursor and deletes no records), plus `Write` for `Requeue` |

`Purge` and `Requeue` need the broadest rights (Redis `DEL`, NATS `PurgeStream`);
give them to a separate operator identity, never to the service that handles
user traffic, and put the application-level authorization described above in
front of them. Redis event consumers need `XREAD` and `XINFO STREAM` on top of
the stream commands (see the Redis package documentation).

## Error Handling

Use `errors.Is` for public sentinel errors:

```go
switch {
case errors.Is(err, eventbus.ErrUnknownJobType):
    // Declare the topology or correct the name.
case errors.Is(err, eventbus.ErrDedupeAmbiguous):
    // Reconcile by stable message/business identity; do not assume failure.
case errors.Is(err, eventbus.ErrNotSupported):
    // Capability is unavailable on the selected driver.
case errors.Is(err, transport.ErrCapacityExceeded):
    // Apply backpressure and alert on broker capacity planning.
}
```

Important errors include:

- `ErrUnknownJobType`
- `ErrAlreadyStarted`
- `ErrBusClosed`
- `ErrBusNotRunning`
- `ErrTopologyKindConflict`
- `ErrConflictingDeclaration`
- `ErrDuplicateHandler`
- `ErrDuplicateSubscriber`
- `ErrUndeclaredTopology`
- `ErrInvalidConfig`
- `ErrInvalidName`
- `ErrInvalidOption`
- `ErrPayloadTooLarge`
- `ErrDedupeUnavailable`
- `ErrDedupeAmbiguous`
- `transport.ErrCapacityExceeded`
- `transport.ErrLeaseLost`

## Custom Transports

A custom driver implements the minimal `transport.Transport` contract:

```go
type Transport interface {
    Producer
    Consumer
    Provisioner
    HealthChecker
    Closer

    Name() string
    Capabilities() Capabilities
}
```

Required behavior includes:

- synchronous durable publication confirmation for durable drivers;
- synchronous consume callbacks with bounded backpressure support;
- joined session-owned goroutines before `Consume` returns;
- exactly one successful `Delivery.Settle` decision;
- source redelivery eligibility after failed settlement;
- topology provisioning and health checks;
- complete transport cleanup within the caller context.

Optional features are exposed only through interfaces such as:

- `SubscriptionProvisioner`
- `PublicationDeduperWithResult`
- `StatsReader` and `SubscriptionStatsReader`
- `DLQAdmin` and `CursorDLQAdmin`
- `SchedulerHealthReader`
- `TopologyValidator`

Do not implement unsupported features as success-returning stubs. Return
`transport.ErrNotSupported` or omit the optional interface.

Drivers may register a factory for `Config.Driver` lookup:

```go
func init() {
    registry.Register("example", func() (transport.Transport, error) {
        return newExampleTransport(), nil
    })
}
```

Use the reusable suites under `eventbus/transport/contracttest` and
`eventbus/contracttest` before advertising a capability.


---

## Consumer Health

`*bus` implements the optional `HealthReporter` interface. Use the
package-level helpers to avoid a direct type assertion:

```go
statuses, err := eventbus.StatusOf(b)  // []ConsumerStatus, error
err := eventbus.ReadyOf(b)             // nil or ErrBusDegraded
```

Wrappers that want to forward health checks must implement `HealthReporter`
themselves and delegate to the inner bus via `StatusOf` / `ReadyOf`.

### Consumer state machine

```
                       Start()
                          │
                          ▼
                      starting
                          │  transport.Consume called
                          ▼
         Pause ──── running ────► reconnecting ──► (backoff) ──► running
                     │   │               │
                     │   │ panic storm   │ bus stopped
                     │   ▼               ▼
                     │  stopped_panic_storm   stopped
                     │
                     │ bus stopped
                     ▼
                   stopped
```

| State | Meaning |
|---|---|
| `starting` | Goroutine launched; first transport session not yet opened. |
| `running` | Inside an active `transport.Consume` call. |
| `reconnecting` | Session ended; waiting for the next reconnect attempt. |
| `paused` | Waiting for `Resume` following an explicit `Pause` call. |
| `stopped_panic_storm` | Stopped after 5 consecutive recovered infrastructure panics (transport consume, worker, heartbeat or settlement). A handler panic does not count: it is a handler failure (outcome `panic`) and the consumer stays `running`. |
| `stopped` | Permanently stopped: bus shut down or supervisor panic. |

### ConsumerStatus fields

| Field | Type | Description |
|---|---|---|
| `Kind` | `TopologyKind` | Task or Event topology. |
| `Name` | `string` | Job type or event name. |
| `Group` | `string` | Handler / subscriber group name. |
| `State` | `ConsumerState` | Current lifecycle state. |
| `ConsecutiveFailures` | `int` | Consecutive sessions that ended with an error. Reset after a session lasting ≥1 minute. |
| `LastFailureCode` | `string` | Error type of the last failing session (`safeErrorType`). |
| `LastSessionStart` | `time.Time` | When the most recent `running` session started. |
| `Abandoned` | `int` | Engine-wide count of handler goroutines currently running past their grace period. Each was settled as a timeout and holds its concurrency key until it returns. |

### Ready semantics

`Ready` returns `nil` only if every consumer is `running` or `paused`.
Any `stopped_*` or `reconnecting` consumer causes it to return `ErrBusDegraded`.

`Ping` (liveness) is unchanged — it checks the transport and the
engine-wide `degraded` flag.

`Ready` does **not** report the engine-wide degraded flag, which `Ping` does
(`ErrBusDegraded`, sticky until `ResetDegraded`). Probe both: `Ready` for
consumer state and `Ping` for transport reachability and degradation.

## Migration And Compatibility

- Update imports to `/v2`; use explicit `WithTransport` wiring rather than
  global client defaults.
- Declare topologies before attaching handlers and starting. Keep namespace,
  naming version and driver topology options consistent across all processes.
- Newly written envelopes are v3, with explicit topology kind and 1-indexed
  attempts. Legacy decoding is compatibility behavior, not a reason to
  hand-author envelopes.
- Broker resource names use collision-safe v2 encoding.
  `WithLegacyResourceNames()` is an explicit migration option, not an automatic
  rename or data migration. Plan consumption and drain of existing resources
  before switching.
- Targeted event layouts require explicit driver markers
  (`WithEventLayoutTargeted()`). Do not mix old broadcast-retry consumers with
  the targeted layout in one deployment namespace.
- Existing Kafka layout-marker topics with an incorrect partition count require
  an intentional migration; see the Kafka namespace notes in the
  [examples guide](../../examples/eventbus/README.md#quickstart).

## Verification

Run from the repository root:

```powershell
go run ./examples/eventbus/v2
go test ./eventbus/... ./examples/eventbus/...
go vet ./eventbus/... ./examples/eventbus/...
```

For lifecycle or concurrency changes also run
`go test -race -count=1 ./eventbus/...`. Untagged Redis tests use local test
sockets; NATS and Kafka live paths need their integration suites
(`-tags=integration`) against disposable brokers. Check each integration test's
broker prerequisites before enabling the tag.

For application tests without a broker use `eventbus/eventbustest`, and accept
narrow interfaces such as `eventbus.Publisher` instead of the full `Bus` (see
[Narrow interfaces and testing](#narrow-interfaces-and-testing)).
