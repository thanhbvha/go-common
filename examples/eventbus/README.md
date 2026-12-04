# EventBus examples

Runnable programs for the `eventbus` module. All payloads and addresses are synthetic local-development defaults. Never put credentials in flags, URLs, logs, headers or payloads; keep them in the process environment.

| Program | Needs a broker | Shows |
| --- | --- | --- |
| [`v2`](v2/README.md) | No | Guided tour of the API on the Memory driver |
| `.` (quickstart) | Optional | Task + event, retry/DLQ/skip, delay, dedupe, headers, stats, graceful drain, on any driver |
| `producer`, `worker`, `subscriber` | Redis, NATS or Kafka | Process boundaries: competing workers and independent subscriber groups |
| `admin` | Redis, NATS or Kafka | Statistics and DLQ list/requeue/purge |
| `observability` | No (an OTLP collector is optional) | OpenTelemetry metrics and tracing, batch, pause/drain/resume, rate limit |
| `benchmark` | Yes (disposable) | Throughput and latency matrix |
| [`chaos`](chaos/README.md) | Docker | Fault drills and soak tests |

Start with `v2`:

```powershell
go run ./examples/eventbus/v2
```

## Quickstart

Memory needs no external service:

```powershell
go run ./examples/eventbus --config ./examples/eventbus/config.example.yaml
go run ./examples/eventbus --config ./examples/eventbus/config.example.env
```

The quickstart declares a task and an event, starts one task handler and two event subscriber groups, then exercises:

- typed payload decoding and validation;
- ACK, deterministic retry, permanent failure to DLQ and an intentional skip;
- `WithDelay` and `WithRunAt`;
- headers, trace injection and ordering keys;
- deduplication, when the driver advertises it (Kafka does not, so that step is skipped);
- health checks, queue statistics, metrics and graceful drain.

The wait is derived from the driver's delay precision; override it with `--wait` (for example `--wait 12s` on a loaded broker).

It composes the repository `config`, `logger` and `utils/graceful` modules around EventBus. On shutdown, cleanup runs in LIFO order: drain EventBus, close the application-owned broker client, flush buffered logs. Each milestone is logged with a structured `driver` field and never includes connection strings or credentials.

Memory is bounded and process-local: all queued, delayed, dedupe and DLQ state is lost when the process exits, and it cannot connect separate producer and worker processes.

## Brokers

The programs connect to services you already run; they never start or stop brokers. Plaintext local defaults are for development only.

```powershell
go run ./examples/eventbus --driver redis --redis-addr 127.0.0.1:6379
go run ./examples/eventbus --driver nats  --nats-urls nats://127.0.0.1:4222
go run ./examples/eventbus --driver kafka --kafka-brokers 127.0.0.1:9092
```

Use a unique `--namespace` for every manual run. Do not `FLUSHDB`, delete shared streams or topics, or purge a DLQ without checking the namespace.

The default namespace is `example_eventbus_v2`. Kafka's `.layout-targeted-v1` control topic must have exactly one partition, and Kafka cannot reduce partitions; the driver refuses to start otherwise. If a namespace has a control topic with another partition count, pick a new namespace, or, only on disposable local infrastructure, delete that namespace's `.layout-targeted-v1` topic and let the driver recreate it. Never do this on shared or production topics.

## Configuration

Precedence: CLI flags, then process environment, then the file chosen with `--config` (or `EVENTBUS_CONFIG_FILE`), then built-in defaults. Files may be `.yaml`, `.yml` or env-format. `config.example.yaml` and `config.example.env` hold only non-secret local defaults; do not commit secrets or production addresses to them.

Process environment variables use the `EVENTBUS_` prefix:

| Variable | Purpose |
| --- | --- |
| `EVENTBUS_DRIVER` | `memory`, `redis`, `nats` or `kafka` |
| `EVENTBUS_CONFIG_FILE` | Optional config file path |
| `EVENTBUS_NAMESPACE` | Isolates all example topology names |
| `EVENTBUS_PROFILE` | Empty or `production` (also `--profile`) |
| `EVENTBUS_WAIT` | How long a finite demo waits (also `--wait`) |
| `EVENTBUS_REDIS_ADDR`, `EVENTBUS_REDIS_PASSWORD` | Redis `host:port` and secret |
| `EVENTBUS_NATS_URLS` | Comma-separated NATS URLs (credentials in URLs are rejected) |
| `EVENTBUS_NATS_CREDS_FILE`, `EVENTBUS_NATS_NKEY_FILE` | NATS credentials / NKey seed file paths |
| `EVENTBUS_KAFKA_BROKERS` | Comma-separated Kafka brokers |
| `EVENTBUS_KAFKA_TLS` | Enable TLS (minimum TLS 1.2) |
| `EVENTBUS_KAFKA_SASL_MECHANISM` | `plain`, `scram-sha-256`, `scram-sha-512` or `oauthbearer` |
| `EVENTBUS_KAFKA_SASL_USERNAME`, `EVENTBUS_KAFKA_SASL_PASSWORD`, `EVENTBUS_KAFKA_SASL_TOKEN` | Kafka SASL secrets |

The flags `--config`, `--driver`, `--namespace`, `--profile`, `--redis-addr`, `--nats-urls`, `--kafka-brokers`, `--kafka-tls` and `--wait` are shared by every program.

Kafka SASL requires TLS in these examples. A real deployment must also configure trusted CA roots and, if needed, client certificates in an application-owned `tls.Config`; the examples never disable certificate verification.

`--profile production` opens the bus with the EventBus production profile. Because the demo runs against single-node local brokers it accepts the cluster-only rules through `Config.ProfileExceptions`, each with a reason; see `applyProductionProfile` in `internal/demo/runtime.go` and the [production profile](../../eventbus/reference/README.md#production-profile) for what a real deployment sets instead.

## Separate processes

Memory is process-local, so use Redis, NATS or Kafka here. Keep the driver and namespace identical in every terminal.

```powershell
# two competing task workers
go run ./examples/eventbus/worker --driver redis --namespace demo_workers
go run ./examples/eventbus/worker --driver redis --namespace demo_workers

# two independent subscriber groups
go run ./examples/eventbus/subscriber --driver redis --namespace demo_workers --group audit
go run ./examples/eventbus/subscriber --driver redis --namespace demo_workers --group notification

# publish one task and one event
go run ./examples/eventbus/producer --driver redis --namespace demo_workers --mode ack
```

Task modes: `ack`, `retry`, `permanent`, `skip`, `slow`. `retry` fails only on attempt one, so the run is deterministic. Start two subscribers with the same `--group` to see instances competing inside one group.

Workers and subscribers wait for `Ctrl+C` or `SIGTERM`, then drain accepted deliveries for up to 15 seconds, stop schedulers, close the broker client and flush the logger.

## Statistics and DLQ administration

Create a permanent failure, then inspect it:

```powershell
go run ./examples/eventbus/producer --driver redis --namespace demo_admin --mode permanent
go run ./examples/eventbus/worker   --driver redis --namespace demo_admin
go run ./examples/eventbus/admin    --driver redis --namespace demo_admin --action stats
go run ./examples/eventbus/admin    --driver redis --namespace demo_admin --action dlq-count
go run ./examples/eventbus/admin    --driver redis --namespace demo_admin --action dlq-list --limit 20
```

Actions: `stats`, `dlq-count`, `dlq-list` (`--limit` 1 to 1000, `--cursor`), `dlq-requeue` (`--ids`) and `dlq-purge` (`--confirm-count`).

Requeue with the printed `DeadLetter.ID`, not an application payload ID:

```powershell
go run ./examples/eventbus/admin --driver redis --namespace demo_admin --action dlq-requeue --ids '<dead-letter-id>'
```

Purge is guarded: pass the count `dlq-count` printed, and the purge is refused if the count has changed:

```powershell
go run ./examples/eventbus/admin --driver redis --namespace demo_admin --action dlq-purge --confirm-count 3
```

The admin prefers cursor pagination when the driver supports it. On Kafka, purge is logical (it advances an admin cursor; physical records stay until retention removes them), and requeue needs complete per-partition prefixes, with administrators serialized across processes.

## OpenTelemetry

With an OTLP gRPC collector listening locally:

```powershell
go run ./examples/eventbus/observability --driver memory --otel-endpoint 127.0.0.1:4317
```

It shows the OpenTelemetry instruments and W3C trace propagation, plus batch enqueue, pause, topology drain, resume, a local rate limit, an ordering-key concurrency limit and a payload-size limit. The Grafana dashboard is `eventbus/dashboards/grafana-eventbus.json`; confirm your collector's Prometheus name translation before importing it.

## Driver differences

| Behavior | Memory | Redis | NATS | Kafka |
| --- | --- | --- | --- | --- |
| Durable across restart | No | Deployment-dependent | JetStream storage-dependent | Broker-dependent |
| Delay precision | 1 ms | 1 s | 1 s | 5 s |
| Dedupe | Yes (process-local) | Yes | Yes | No |
| Broker ordering | No | No | No | Within a source partition |
| DLQ admin and statistics | Yes (process-local) | Yes | Yes | Yes |

All drivers are at-least-once, so handlers must be idempotent. Pause and resume affect only the local process. The shared demo helper applies driver-specific topology options only to that driver (Redis stream bounds, NATS ACK/fetch bounds, Kafka partitions, replication, retention and fetch wait).

## Benchmark

`benchmark` runs a payload × concurrency × workload matrix against one driver and prints machine-readable JSON.

```powershell
go run ./examples/eventbus/benchmark --driver redis --workload immediate --payload-kb 1 --concurrency 10 --messages 1000
```

Flags: `--workload` (`immediate`, `delayed`, `retry10`, `retry50`), `--payload-kb` (1, 10, 100), `--concurrency` (1, 10, 100), `--messages`, `--duration` with `--rate` for paced mode, `--preload`, `--timeout`, `--samples-jsonl`, `--heap-profile` and `--goroutine-profile`.

`run-matrix.ps1` / `run-matrix.sh` run all 36 combinations (4 workloads × 3 payloads × 3 concurrencies). Unlike the other programs, they **do** start disposable Docker brokers from `eventbus/testdata/benchmark/compose.yaml` and remove them with their volumes afterwards. They need `go`, `docker`, `jq` and `python3`, and write artifacts under `eventbus/testdata/benchmark/artifacts`. Use `--validate-only` to check the arguments without running anything.

## Verification

```powershell
go test ./examples/eventbus/...
go vet ./examples/eventbus/...
go test ./eventbus/...
```

These need no broker. The benchmark's `performance_test.go` and everything in `chaos` run only with `-tags=integration`.

## Best Practices

- All drivers are at least once: handlers must be idempotent.
- Use a unique `--namespace` per manual run. Never `FLUSHDB`, delete shared streams or topics, or purge a DLQ without checking the namespace.
- Keep credentials in the process environment, never in flags, URLs, logs, headers or payloads.
- Kafka SASL requires TLS; never disable certificate verification. Configure trusted roots in an application-owned `tls.Config`.
- Shut down in order: drain the bus, close the broker client, then flush logs.
