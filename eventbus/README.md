# EventBus v2

EventBus provides competing-consumer **tasks** and fan-out **events** with independent subscriber groups through one Go API, over four transports: Memory, Redis Streams, NATS JetStream and Kafka. Applications explicitly declare topologies, attach handlers, inject a transport, and manage startup and drain.

- **Task**: one logical worker group; instances compete, and each delivery is handled by one member.
- **Event**: independent delivery per named subscriber group.

Delivery is **at least once**, not exactly once. Handlers must be idempotent.

Module path: `github.com/thanhbvha/go-common/v2/eventbus`. The full API, driver setup, configuration, operations and security details are in the **[reference](reference/README.md)**.

## Try it

From the repository root (no broker needed):

```powershell
go run ./examples/eventbus/v2
```

Expected output:

```text
v2 complete: batch=5 duplicate=true task_calls=8 event_groups=2 dlq=0
```

Memory is bounded and process-local: all state disappears when the process exits. Use a broker-backed driver for separate processes or durable delivery. More examples: [Runnable examples](reference/README.md#runnable-examples).

## Minimal application

```go
cfg := eventbus.DefaultConfig()
cfg.Namespace = "reports_v2"
bus, err := eventbus.Open(cfg, eventbus.WithTransport(memory.New()))
if err != nil { return err }
defer func() {
    ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
    defer cancel()
    _ = bus.Close(ctx)
}()

if err := bus.DeclareTask("report.generate", eventbus.WithMaxAttempts(3)); err != nil { return err }
if err := bus.HandleTask("report.generate", eventbus.Handle(
    func(ctx context.Context, job eventbus.Job, p Report) error {
        if p.Account == "" {
            return eventbus.MarkPermanent(errors.New("account required")) // straight to DLQ
        }
        return generate(ctx, job.ID(), p) // must be idempotent
    })); err != nil { return err }

if err := bus.Start(ctx); err != nil { return err }
return bus.Enqueue(ctx, "report.generate", Report{Account: "demo"})
```

`Handle[T]` decodes JSON. A successful decode is not a trusted request: validate the payload, authorization, ownership and tenancy inside the handler.

## Tasks and events

| Intent | Declaration | Handler | Publication |
| --- | --- | --- | --- |
| Competing workers | `DeclareTask` | `HandleTask` | `Enqueue`, `EnqueueWithResult` |
| Independent delivery per group | `DeclareEvent` | `Subscribe(event, group, handler)` | `Publish`, `PublishWithResult` |

- Declare topologies and attach handlers before `Start`; declarations are frozen afterwards.
- A producer-only process declares the same topology without handlers and calls `Start` to provision resources.
- Redis, NATS and Kafka events **require** the driver's `WithEventLayoutTargeted()` option in every producer and subscriber process.
- Use `WithSubscriberGroups(...)` on `DeclareEvent` so a producer provisions groups that start later.

Details: [Tasks and events](reference/README.md#tasks-and-events).

## Handler results

| Handler returns | Decision |
| --- | --- |
| `nil`, `MarkSkip(reason)` | ACK |
| Ordinary error | Retry per `RetryPolicy`, then DLQ at `MaxAttempts` |
| `MarkRetryAfter(err, d)` | Retry after `d` |
| `MarkPermanent(err)` | DLQ immediately |
| Panic | Recovered, retried as a handler failure |

`MaxAttempts` counts the first execution. A handler interrupted by `ProcessTimeout` must return `ctx.Err()`; returning `nil` after the deadline is still retried. See [Handler outcomes](reference/README.md#handler-outcomes), [sessions and settlement](reference/README.md#sessions-settlement-and-leases) and [panic isolation](reference/README.md#panic-isolation).

## Configuration

Start from `DefaultConfig()`:

| Setting | Default | Meaning |
| --- | --- | --- |
| `Namespace` | `eventbus` | Broker resource isolation |
| `ProcessTimeout` | 30s | Cooperative handler timeout |
| `Concurrency` / `Prefetch` | 10 / 20 | Workers and buffered deliveries per task or subscriber |
| `MaxAttempts` | 5 | Total permitted attempts |
| `MaxPayloadBytes` | 1 MiB | Complete serialized envelope limit |
| `Profile` | empty | `"production"` enforces the production checklist at `Open`/`Start` |

All fields, topology options and limits (which are per process): [Configuration](reference/README.md#configuration), [Topology options](reference/README.md#topology-options), [Production profile](reference/README.md#production-profile).

## Publishing

- `WithDelay` / `WithRunAt` schedule delivery ([Scheduling](reference/README.md#scheduling)).
- `WithMessageID`, `WithDedupeKey`, `WithDedupeTTL` and the `*WithResult` methods identify and deduplicate publications. Kafka has no publication dedupe ([Identity and deduplication](reference/README.md#publication-identity-and-deduplication)).
- `EnqueueBatch*` is bounded (1,000) and non-atomic ([Batch publication](reference/README.md#batch-publication)).
- Retry can reorder messages on every driver ([Ordering and concurrency keys](reference/README.md#ordering-and-concurrency-keys)).

A publication error can be ambiguous: the broker may have accepted the message before the response was lost.

## Drivers

Prefer `Open(cfg, WithTransport(tr))` with one transport per bus. The bus closes its transport on shutdown; close application-owned broker clients **after** draining.

| Driver | Storage and settlement | Main limits |
| --- | --- | --- |
| Memory | Process-local | Non-durable; cannot connect processes |
| Redis Streams | Persistence-dependent; atomic retry/DLQ | Redis 6.2+, capacity and retention configuration |
| NATS JetStream | Storage-dependent; publish before ACK | JetStream required; durable consumers and targeted event layout |
| Kafka | Broker-dependent; publish before offset commit | Partition ordering; no publication dedupe |

Read guarantees through `eventbus.CapabilityProvider`; `transport.ErrNotSupported` means the driver lacks a capability. Setup and options: [Opening a bus](reference/README.md#opening-a-bus), [Driver setup](reference/README.md#driver-setup), [Capability matrix](reference/README.md#driver-capability-matrix).

## Lifecycle and operations

1. `Open`, declare, attach handlers.
2. `Start(ctx)` provisions resources and launches consumers; the context bounds startup only.
3. Publish; monitor `Ping`, `eventbus.ReadyOf(bus)` (probe both) and stats.
4. `Drain(ctx)` / `Close(ctx)` with a fresh deadline. Shutdown is terminal.

`Pause`, `DrainTopology` and `Resume` are process-local controls. Use `TaskRef`/`EventRef` with `TopologyStats` and the DLQ APIs (requeue by `DeadLetter.ID`; purge is destructive).

See [Lifecycle and shutdown](reference/README.md#lifecycle-and-shutdown), [Consumer health](reference/README.md#consumer-health), [Statistics and DLQ administration](reference/README.md#statistics-and-dlq-administration), [Observability](reference/README.md#observability) and the [operations runbook](runbook.md).

## Security

Never put credentials or personal data in topology names, headers, logs or metric labels. Payloads are stored as JSON in the broker and are not encrypted by EventBus. Protect DLQ and admin operations with `Config.AdminHook`. See [Security and safety](reference/README.md#security-and-safety).

## Testing and verification

```powershell
go run ./examples/eventbus/v2
go test ./eventbus/... ./examples/eventbus/...
go vet ./eventbus/... ./examples/eventbus/...
```

Use `eventbus/eventbustest` for broker-free application tests and accept narrow interfaces such as `eventbus.Publisher` ([Narrow interfaces and testing](reference/README.md#narrow-interfaces-and-testing)). NATS/Kafka live paths need `-tags=integration` against disposable brokers.

## More

[Typed topics](reference/README.md#typed-topics) · [Middleware](reference/README.md#typed-handlers-and-middleware) · [Error handling](reference/README.md#error-handling) · [Custom transports](reference/README.md#custom-transports) · [Migration and compatibility](reference/README.md#migration-and-compatibility)
