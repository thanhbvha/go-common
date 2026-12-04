# EventBus chaos and soak harness

Fault drills and a long soak that check one thing: **a message whose `Publish` succeeded is never lost**, whatever happens to the broker.

Everything here is test code behind the `integration` build tag. It **starts and breaks Docker containers**, so every test is skipped unless you opt in. Normal `go test` and CI never run it.

## What it touches

Only containers and networks it creates itself, named `eb-chaos-…` and labelled `go-common.eventbus.chaos=<run id>`. Each fault is applied to a container this run created (the harness refuses any other name), and cleanup removes only those, including their anonymous volumes. It uses fixed `docker` argument lists and never a shell. It does not use `iptables`, `tc` or toxiproxy, so it needs no root, only access to the Docker daemon.

Brokers are single-node: Redis 7.4.7, NATS 2.11 with JetStream, Kafka 3.9.1 (KRaft).

## Run

```bash
# Fault drills: 3 drivers x 5 faults, plus Redis without persistence (~9 minutes)
EVENTBUS_CHAOS=1 EVENTBUS_CHAOS_OUT=/tmp/chaos \
  go test -tags=integration -count=1 -timeout 60m -run 'TestChaos' -v ./examples/eventbus/chaos

# Soak: one driver, any duration of at least 2 minutes
EVENTBUS_SOAK_DURATION=60m EVENTBUS_SOAK_DRIVER=redis EVENTBUS_CHAOS_OUT=/tmp/chaos \
  go test -tags=integration -count=1 -timeout 110m -run 'TestSoak$' -v ./examples/eventbus/chaos

# Soak with the hung-handler phase (skipped unless EVENTBUS_SOAK_HANG is set)
EVENTBUS_SOAK_HANG=1 EVENTBUS_SOAK_DURATION=10m EVENTBUS_SOAK_DRIVER=kafka \
  go test -tags=integration -count=1 -timeout 30m -run 'TestSoakHungHandlers' -v ./examples/eventbus/chaos

# Hung-handler tests on their own
go test -tags=integration -count=1 -run 'TestHungHandlers|TestAbandonedHandlerKey' -v ./examples/eventbus/chaos
```

| Variable | Meaning |
| --- | --- |
| `EVENTBUS_CHAOS=1` | Enable the fault drills |
| `EVENTBUS_SOAK_DURATION` | Soak length (for example `10m`, `60m`); at least `2m` |
| `EVENTBUS_SOAK_DRIVER` | Driver for the soak: `redis`, `nats` or `kafka` |
| `EVENTBUS_SOAK_HANG` | Enable the hung-handler soak |
| `EVENTBUS_CHAOS_OUT` | Directory for one JSON result file per drill or soak |

The ledger and trend helpers have ordinary unit tests: `go test ./examples/eventbus/chaos`.

## How a drill decides

A producer numbers every message `1, 2, 3, …` and records the number as **acked** only when `Publish` returns success. The handler records each delivery. After the fault, the ledger reports:

| Field | Meaning | Allowed |
| --- | --- | --- |
| `lost` | acked but never delivered | **0** (the test fails) |
| `duplicate_deliveries` | deliveries beyond the first | yes (at-least-once) |
| `delivered_not_acked` | delivered although `Publish` reported failure | yes (an ambiguous publish: the broker kept it) |
| `publish_resume_seconds` | broker serving again to the first successful `Publish` | reported |
| `recovery_seconds` | broker serving again to 2 s of every consumer `running` and `Ready` nil | reported |
| `drain_seconds` | until every acked message was delivered | reported |

`recovery_seconds` is a weak signal: the NATS and Kafka clients reconnect inside the library and the consumer never leaves `running`, so it reads 0. Use `publish_resume_seconds` and `drain_seconds`.

## Faults

| Fault | What happens |
| --- | --- |
| `restart` | SIGTERM |
| `kill` | SIGKILL |
| `outage` | stop, wait 8 s, start |
| `pause` | socket stays open, nothing answers, 8 s |
| `network` | `docker network disconnect`, 8 s |

A killed process keeps the kernel page cache, so none of these models a host power loss. Single-node brokers mean no failover, leader election, rolling restart or multi-broker partition. Loopback latency means the timings exclude a real network.

`TestChaosRedisWithoutPersistence` repeats a drill on Redis with persistence off (`appendonly no`) to show that killing the broker then loses queued messages; that test is expected to observe loss.

## Soak phases

Five equal phases: `warmup`, `dlq` (10% of messages fail permanently), `slow` (the broker is paused for 3 s every 20 s), `recovery`, `quiet`.

After the run it compares the end of the quiet phase with the end of warmup for goroutines, heap and RSS. It fails if one grew by more than 25% (30% for RSS) **and** by more than an absolute allowance (30 goroutines, 20 MiB heap, 40 MiB RSS). Both must be exceeded, so a small process does not fail on a large percentage.

RSS is measured minus the harness's own ledger, which commits 8 bytes per message. The broker container's memory is reported but does not fail the run, because a broker grows with its retention.

## Hung handlers

A hung handler ignores cancellation. These tests check that it does not stop consumption:

- `TestHungHandlersDoNotStopConsumption` hangs 16 handlers (more than Redis's capacity of 12), checks that consumption continues while all are hung, and that nothing is lost.
- `TestAbandonedHandlerKeyIsHeldAndOtherKeysKeepFlowing` checks that a hung handler's concurrency key stays held (no overlapping executions of one message) while other keys keep flowing.
- `TestSoakHungHandlers` adds a phase in which 0.5% of handlers hang, and checks that goroutines return to the baseline once they are released. The goroutine check subtracts 2 goroutines per abandoned handler (the handler and its watcher).

## Best Practices

- Run it only on a machine where starting and breaking Docker containers is acceptable; it touches only containers it created itself.
- The tests carry the `integration` tag and never run in normal `go test` or CI.
- Judge a run by the ledger (`lost` must be 0), not by `recovery_seconds`.
