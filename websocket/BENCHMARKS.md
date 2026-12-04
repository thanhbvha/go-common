# WebSocket measurements

Core microbenchmarks, a broker sampling run, and how to reproduce them. All
numbers come from a development workstation with `GOMAXPROCS=4`; they are
baselines for your own measurements, not capacity guarantees.

## Core microbenchmarks

Five runs of 10,000 iterations; values are medians.

| Benchmark | ns/op | B/op | allocs/op |
|---|---:|---:|---:|
| BenchmarkConnectionSend | 62.77 | 48 | 1 |
| BenchmarkDataStructureMemory | 905.7 | 7657 | 11 |

Connections share their shard's immutable config. These figures exclude socket
buffers, TLS, kernel resources, registry metadata and active handler work.

## Fan-out harness

Each iteration verifies and drains every recipient, keeps the audience fixed, and cleans up connections and executors. Five runs of 1,000 iterations:

| Benchmark | Recipients | Median ns/op | B/op | allocs/op |
|---|---:|---:|---:|---:|
| BenchmarkSendToRoom | 100 | 8760 | 2128 | 6 |
| BenchmarkBroadcast100 | 100 | 9735 | 923 | 2 |
| BenchmarkBroadcast1000 | 1000 | 62076 | 8320 | 3 |

## Real broker enqueue sampling

A two-gateway example test used real Redis, an embedded NATS JetStream server, separate worker/router roles, real WebSocket clients and 100 direct routing samples to a connected user. One local smoke run, without the race detector:

| Targeted transport | p95 | p99 | Samples/second |
|---|---:|---:|---:|
| Redis Pub/Sub + registry | 243.673 µs | 265.752 µs | 7,862.6 |
| NATS Core + Redis registry | 529.206 µs | 675.430 µs | 5,538.8 |

These are smoke measurements, not a broker ranking or capacity claim: one serial producer, two small clients, no TLS, local broker processes, and each sample includes registry lookup plus gateway enqueue acknowledgement but excludes business-task persistence and client receipt. Rerun with production-like payloads, concurrency, slow consumers, TLS, node count and reconnect churn before sizing a deployment.

The contract suite verifies that user delivery contacts only nodes holding sessions. Rooms fan out once per hosting node and return compact recipient counts, so broker result size does not grow with room population. Redis session and room lease refreshes use pipelines of at most 256 operations; destination fan-out has at most 32 workers and the transport at most 1,024 pending requests. Manager stats expose inbound and executor queue-wait buckets as `eventQueueLatency`.

## Reproduce

```bash
GOMAXPROCS=4 go test -run '^$' -bench '^(BenchmarkConnectionSend|BenchmarkDataStructureMemory)$' -benchmem -benchtime=10000x -count=5 ./websocket/core
GOMAXPROCS=4 go test -run '^$' -bench '^(BenchmarkSendToRoom|BenchmarkBroadcast100|BenchmarkBroadcast1000)$' -benchmem -benchtime=1000x -count=5 ./websocket/core
go test -run '^$' -bench '^BenchmarkGatewayDelivery$' -benchmem -benchtime=500ms -count=3 -cpu=4 ./websocket/routing
go test -tags=integration -count=1 -v ./examples/websocket/cluster
```

Redis registry benchmarks live in `websocket/routing/redis/*_benchmark_test.go`
and need a disposable Redis. For a Linux/TLS soak with Redis outages, run
`python examples/websocket/soak/run.py all` (Docker only).

For CPU and heap profiles, add `-cpuprofile /tmp/ws-cpu.pprof -memprofile /tmp/ws-heap.pprof -o /tmp/ws-core.test` to a focused benchmark run and inspect with `go tool pprof`. For sustained socket load use `examples/websocket/loadtest`; for enqueue sampling use the cluster example's `-role load`. Record connection count, recipients, drop count, goroutine count, RSS, payload size, broker traffic and queue occupancy alongside latency.
