# EventBus operations runbook

For the person on call for an application that embeds `eventbus`. It maps each alert in [`dashboards/alerts.yaml`](dashboards/alerts.yaml) to what to check and what to do, then covers DLQ triage, maintenance and upgrades. Metric names assume the default OpenTelemetry to Prometheus translation; confirm them against your collector.

Delivery is at-least-once: a message can be handled more than once after a crash, a lost lease, a rebalance or a failed settlement. Handlers must be idempotent.

## First checks

1. **Ready?** `eventbus.ReadyOf(bus)` is `nil` only when every consumer is `running` or `paused`. `eventbus.StatusOf(bus)` lists each consumer's state, consecutive failures and `LastFailureCode` (the Go error type, never the message).
2. **Broker reachable?** `bus.Ping(ctx)` checks the transport **and** the engine-wide degraded flag. A degraded bus makes `Ping` return `ErrBusDegraded` while `ReadyOf` stays `nil`, so probe both.
3. **What is queued?** `TopologyStats(ctx, eventbus.TaskRef(name))` or `SubscriberStats(ctx, event, group)` report pending, delayed, in-flight, DLQ, lag and oldest age. Check the `Known` flags: unknown is not zero. Metric gauges for these exist only if the application polls them.
4. **Anything dead-lettering?** `CountDeadLetters`, then `ListDeadLetters` (see [DLQ triage](#dlq-triage-and-redrive)).

## Consumer states

| State | Meaning | Recovers by itself? |
| --- | --- | --- |
| `starting` | First session not open yet | yes |
| `running` | Inside `transport.Consume` | n/a |
| `reconnecting` | Session ended, backing off (`Config.Reconnect`) | yes |
| `paused` | Waiting for `Resume` after `Pause` | no, by design |
| `stopped_panic_storm` | 5 consecutive recovered **infrastructure** panics (consumer, worker, heartbeat, settlement, transport). A panicking **handler** does not cause it | only if `Config.PanicStormCooldown > 0`; otherwise `RestartConsumer` |
| `stopped` | Bus shut down, or a supervisor panicked | no: fix the cause and restart the process |

## Alerts

### EventBusConsumerNotRunning (critical)

A consumer has not been `running` for 2 minutes and is not paused.

1. `StatusOf(bus)`. A `starting` that never ends means the first session cannot open: broker down, bad credentials, missing topic or stream, or a layout marker mismatch. `reconnecting` means sessions keep ending.
2. Read `LastFailureCode` and the log line `transport consume session ended`.
3. Check the broker from this host: network, DNS, TLS, credentials. After a broker restart it usually heals itself.
4. If a Kafka or NATS topology changed (partitions, layout marker), the consumer refuses to start by design. Do not delete the marker topic; see [Upgrades](#upgrades-and-rollback).

### EventBusConsumerStopped (critical)

- `stopped_panic_storm`: find and fix the panic first. The stack is in the log line `consumer panic recovered`, `worker panic recovered`, `heartbeat panic recovered` or `settlement panic recovered` (source locations only, no values). It is usually a driver or custom-transport bug, or a panicking `Logger`/`Metrics`/`Tracer`. Then call `eventbus.RestartConsumerOf(bus, ctx, ref, group)` (`group` is empty for a task).
- `stopped`: restart the process.

A panicking handler does not stop the consumer; it is retried and shows up as `EventBusHandlerFailures` with outcome `panic`.

### EventBusAbandonedHandlers (warning)

A handler ignored cancellation for longer than `Config.HandlerAbandonGrace` after `ProcessTimeout`. Go cannot kill a goroutine, so it keeps running. The engine stops waiting for it:

- the worker slot is released and the heartbeat ends;
- the delivery is settled as a timeout (retry, then DLQ at `MaxAttempts`; error code `handler_abandoned`);
- the hung handler's own result, if it ever returns, is discarded;
- its **concurrency key stays held until the handler returns**, so a retry never runs beside it while other keys keep flowing.

What to do:

1. Make the handler pass its `ctx` to every blocking call (database, HTTP, RPC). That is the fix.
2. **Expect duplicates**: the hung handler may still be applying its effect while the message is retried.
3. **Kafka slows down**: one delivery per partition is in flight, so each hung handler delays its partition by about `ProcessTimeout + HandlerAbandonGrace`.
4. At `Config.MaxAbandonedHandlers` the bus is marked **degraded** (`Ping` fails, `ReadyOf` does not). Goroutines are not reclaimed until the handlers return, so the signal exists to make an orchestrator restart the process. After the handlers have returned, clear it with `bus.(interface{ ResetDegraded(context.Context) error }).ResetDegraded(ctx)`; it is not on the `Bus` interface and has no `...Of` helper. It goes through `AdminHook`.

### EventBusReconnectStorm (warning)

More than one reconnect per 10 seconds for 10 minutes. The broker or network is unstable, or a topology or credential problem ends every session at once. Check broker health and the `transport consume session ended` log line, which carries the error type.

### EventBusDeadLetters / EventBusDLQGrowing (warning)

See [DLQ triage](#dlq-triage-and-redrive). `EventBusDLQGrowing` fires only if the application polls `TopologyStats`.

### EventBusLeaseLost (warning)

A lease expired or could not be renewed, so the message was left for redelivery while possibly still processing. Handlers run longer than the broker lease: compare `ProcessTimeout` with the driver's `ack_wait` (Redis, NATS) or Kafka's rebalance timeout (about 60s by default). Raise the broker setting or lower `ProcessTimeout`; the production profile warns about this at `Start` (`timing`). Expect duplicates meanwhile.

### EventBusHandlerFailures (warning)

Handlers keep timing out (`outcome=timeout`) or panicking (`outcome=panic`). For legitimately slow work raise `ProcessTimeout` per topology with `WithProcessTimeout`; otherwise fix the slow dependency or the panic. A handler that returns `nil` after the deadline is still counted as a timeout and retried.

### EventBusSettlementErrors (critical)

More than 5% of ack/retry/DLQ settlements fail. The engine retries a failed settlement `Config.SettleRetries` times, then ends the session so the driver can recover the unsettled source; messages are redelivered and may be processed twice. Look for broker errors (leader election, ACL change, disk, stream `MAXLEN`) and the log line `delivery settlement failed`.

### EventBusOldestMessageTooOld / EventBusLagHigh (warning)

Consumers are not keeping up, or one is down (check `StatusOf` first). Then:

- **Hot key**: a concurrency key with a long backlog holds worker slots while it waits and delays other keys of the same topology. Check `key_wait.duration` and move the hot key to its own task.
- **Too few workers**: raise `WithConcurrency` and `WithPrefetch` on the topology, within `Config.MaxInflightBytes`.
- **Kafka**: throughput does not scale with partitions alone.

## DLQ triage and redrive

1. `CountDeadLetters(ctx, ref)` and `ListDeadLetters(ctx, ref, cursor, limit)` (cursor pagination, oldest first). Each record has a fixed `Reason` and, only if `Config.DLQErrorDetail` is `redacted`, a `Detail` produced by your own `Redactor`.
2. Decide from the reason:
   - `decode_error`, `invalid_*`, `topology_*_mismatch`: the producer sent something the consumer cannot read. Fix the producer; redriving fails the same way.
   - `max_attempts_exceeded`: the handler failed every attempt. Fix the cause (outage, bug), then redrive.
   - `permanent_error`: the handler said not to retry. Redrive only after a code fix.
   - `payload_too_large`: raise `MaxPayloadBytes` on the topology (within the broker's record limit) or shrink the payload.
3. Run `eventbus.RedriveDeadLettersOf(bus, ctx, ref, DLQFilter{..., MaxRecords: n}, RedriveOptions{DryRun: true})` first. `MaxRecords` is mandatory (1 to 10,000). Then run it for real, with `RatePerSecond` if the downstream needs protecting. Or use `RequeueDeadLetters` with specific `DeadLetter.ID` values, never application message IDs.
4. **Kafka** requeues only the complete oldest prefix of each partition and rejects a selection that skips older records, so a filtered redrive can fail whole (`Failed` counts the batch). Redrive by prefix.
5. Purge is destructive: use `PurgeDeadLettersConfirmedOf` with the count you saw.
6. Every admin operation (requeue, purge, redrive, pause, resume, drain, restart, reset) goes through `Config.AdminHook` if set, and writes one audit line with counts only. A hook error or panic denies it (`ErrAdminDenied`).

## Pause, drain and maintenance

- `Pause(ctx, name)` stops **local** intake for one topology and accepted deliveries finish; `Resume` restarts it; `DrainTopology` pauses and waits. They are per process: with N instances, pause all N. They are not a broker-wide lock.
- `WithRateLimit`, `WithConcurrencyKeyLimit` and `WithConcurrency` are also per process: with N instances the real limit is N times the configured value.
- Shutdown with `Drain(ctx)` and a fresh deadline. Set `Config.ShutdownTimeout` so a stuck handler cannot hold the process forever. On expiry workers are canceled and uncertain sources stay unsettled for redelivery.
- Redis keeps the queue only if persistence is on: with `appendonly no`, killing the broker loses queued messages. Set `appendonly yes`.

## Upgrades and rollback

- **Keep namespace, resource-name version and driver topology options identical in every producer and consumer process.** Mixed values split traffic across different broker resources.
- **Event layout markers**: Redis, NATS and Kafka events need the driver's `WithEventLayoutTargeted()` in every process. Do not run old broadcast-retry consumers against a targeted layout. A Kafka layout topic with the wrong partition count needs a deliberate migration; the driver refuses to start rather than guess.
- **`WithLegacyResourceNames()`** is a migration window, not an automatic rename. Drain existing resources before switching.
- **Do not change the envelope.** New messages are `v:3`; a consumer that sees `v:4` dead-letters it (`decode_error`). There is no content-type field, so never change what a payload means (including its codec) on an existing topology: declare a new topology instead.
- **Rolling order** for any change you cannot prove is wire-compatible: upgrade consumers first, producers last. Roll back in the reverse order.
- Rollback does not undo broker resources or DLQ records already written. A DLQ record with `Detail` written by a newer version is read by an older one with the unknown field ignored.
