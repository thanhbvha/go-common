# Targeted realtime routing

An opt-in layer on top of the WebSocket core. Existing constructors, text-frame envelopes, local shard APIs and legacy pub/sub remain available.

A `Gateway` owns tenant-scoped local user/session and room indexes. A `Router` resolves Redis session leases and groups delivery by gateway. NATS Core and Redis Pub/Sub implement the same request/result contract, and neither stores offline notifications.

The README of the parent module covers architecture, the delivery contract, configuration defaults and shutdown order. This page covers what is specific to routing.

## Wiring

```go
registry := redisrouting.NewRegistry(redisClient, "my-app")
delivery := redisrouting.NewTransport(redisClient, "my-app")
// Alternative: natsrouting.NewTransport(natsConn, "my-app")
// Tests/single process only (ValidateProduction rejects it for a cluster):
// memory.NewRegistry() + memory.NewTransport(memory.NewBus(), "my-app")

gateway, err := routing.NewGateway(routing.GatewayConfig{
    Registry:  registry,
    Transport: delivery,
})
// Check err, then start with a startup deadline.
err = gateway.Start(startupCtx)

config := core.DefaultManagerConfig()
config.Distributed = gateway
manager := core.NewManagerWithConfig(config)

router, err := routing.NewRouter(routing.RouterConfig{
    Registry:  registry,
    Transport: delivery,
})
result, err := router.SendToUser(ctx, "tenant", "user", payload, stableMessageID)
// Check err and result.Retryable(). result.Count(routing.Enqueued) counts sessions.
```

Imports: `websocket/core`, `websocket/routing`, `websocket/routing/redis` (alias `redisrouting`) and optionally `websocket/routing/nats` (alias `natsrouting`). Check every returned error.

A router-only transport starts with `Start(ctx, routing.NewID(), nil)`. A transport belongs to one process incarnation and has two fixed subscriptions, independent of connection count. Node IDs default to UUIDs; custom IDs must be unique per incarnation, including across rolling restarts.

Setting `ManagerConfig.Distributed` substitutes a noop legacy pub/sub manager. Use the Router for cross-node traffic and do not also call legacy publication methods for the same message. Legacy local send APIs keep their shard-scoped behavior; the new APIs always require a tenant.

`AuthenticateIdentity` must supply tenant and user and may supply a stable session ID. Without one, the manager generates an ID per physical connection. Reusing a session ID replaces that logical session's location with a new fencing token; other session IDs remain independent devices or tabs.

## Guarantees and limits

- `Enqueued` means accepted into the gateway queue. Socket writes and client receipt can still fail afterwards. `Connection.Enqueue` returns distinct `ErrConnectionClosed` and `ErrSendQueueFull`; `Send` is true only on acceptance.
- Rooms resolve node membership and deliver across all matching local shards. Room results hold recipient `Counts` and compact node/status outcomes, so a response does not grow with the number of members.
- The default routing deadline is 5 seconds. Stale and not-found locations get at most two re-resolves. Unknown results and queue-full are returned to the caller; EventBus bridge redelivery follows EventBus's retry policy.
- A missing result is `Unknown`, even if publication succeeded. Reuse the same message ID when retrying. Gateway dedupe lasts 1 minute and holds at most 100,000 entries by default, with constant-time bounded eviction. Eviction, restart and retries beyond the window can produce duplicates.
- There is no client ACK, offline inbox or replay, exactly-once delivery, global ordering or automatic cluster broadcast fallback. FIFO is the order of successful enqueue on each connection.
- The gateway lease TTL defaults to 30 seconds with renewal every TTL ÷ 3. Sessions and rooms renew in bounded pipelines, and expired nodes disappear from resolution. An expired gateway stops admission and delivery until reconciliation succeeds. A superseded session is closed when renewal detects fencing, so cross-node takeover is bounded by the lease/renewal window.
- The Redis registry defaults to 1,000 sessions per tenant/user; set `redisrouting.WithMaxSessionsPerUser` alongside application quotas. Expired session records are pruned even when another device keeps the user hash alive, and a short lease does not shorten another session's or room member's TTL.
- Redis keys used together in Lua share a tenant hash slot, which is what lets it work with `redis.UniversalClient`. One tenant occupies one slot, so measure hot-tenant workloads before choosing Redis Cluster placement.
- Each routing call uses at most 32 destination workers. The transport allows at most 1,024 pending requests and bounds encoded messages to 2 MiB. The default raw payload limit is 1 MiB; broker limits must fit JSON/base64 and envelope overhead, so lower the payload limit where necessary.

`Gateway.Stats` reports session, room and dedupe counts, lease failures, accepted and rejected enqueues, `UnregisterFailures` (failed cleanup attempts, including canceled ones) and `UnregisterRetries` (retries actually started). `Router.Stats` reports attempts, unknowns and partial results. Counters never label user or session IDs.

## Session lifecycle and failure recovery

**Ordering.** Lifecycle operations are ordered per logical session, not per gateway. Waiting for a session gate or registry permit honors the caller's deadline, and `GatewayConfig.RegistryConcurrency` (default 32) bounds registry operations. `Remove` detaches local indexes before waiting for registry work, even if its budget has expired. Per-session gates stay held across renew and room refresh so a delayed renewal cannot race a successful remove/leave and recreate its metadata; replacement and fencing close callbacks run after those gates are released.

**Delivery.** Recipients are snapshotted under the index mutex and enqueued outside it. A separate cancellable gate preserves enqueue order and dedupe per session. The dedupe cache has up to 64 stripes with capacity divided between them, so hash skew can evict entries before aggregate capacity is reached. No callback or socket close runs under the shared mutexes. Slow-consumer closure marks the connection closed immediately and schedules at most one network closer.

**Renewal.** Redis implements the optional `SessionLeaseRenewer.RenewBatch`, which returns a result for every input and continues past stale sessions across 256-session chunks. The gateway fences only stale owners and refreshes rooms only for renewed sessions; any other failure prevents extending gateway readiness. A custom registry may implement only `SessionRegistry`: the legacy path then uses resolve for fencing and waits for a successful renewal before extending readiness.

**Replacement.** A replacement is locally routable while its registration is in flight. The old connection is closed only after the registry confirms, and on a registration error its local indexes are restored. An ambiguous network error may still mean Redis accepted the new generation; a later renewal fences the old owner if needed. This is not a transactional rollback of a remote registration.

**Unregister.** Local indexes are detached before broker work. Cleanup is attempted at most three times, with 10 ms and 20 ms backoffs inside the supplied context; invalid, stale and context errors are not retried. A persistent failure is returned and counted, and lease expiry remains the final recovery path. There is no unbounded background retry queue. Redis implements the optional `SessionRemover`, which removes a session generation and its known room memberships in one tenant-slot Lua call; delayed cleanup removes only the old generation's room members. Direct registry `Remove` keeps its session-only contract, so use `RemoveSession` with the known rooms when room cleanup is needed.

**Gateway close.** `Gateway.Close` atomically closes operation admission, cancels and joins in-flight operations and the renewal loop, then closes the transport. A registration response that arrives after cancellation cannot commit locally; the gateway runs generation-fenced cleanup with a fresh five-second budget. Close can time out if a registry or callback ignores cancellation, so retry with a fresh context before releasing borrowed clients. NATS subscription cancellation joins running callbacks, and RPC `Close` tracks callbacks independently. After Close, `Remove` can still detach local indexes but returns unavailable rather than starting registry I/O, so shut down managers before closing their borrowed gateway.

**Manager shutdown.** Shutdown rejects upgrades and starts shard shutdown concurrently. Shards detach their maps, stop outbound admission and flush accepted messages in FIFO order before closing sockets; new inbound business intake is discarded once a connection starts draining. `ManagerConfig.DrainTimeout` (default 5 seconds) bounds the outbound drain and the first Shutdown caller's deadline also applies. The budget is shared across shards, and `Connection.Drain` also covers the registration window before `Run`.

An expired drain budget forces socket close. Shutdown retains drain errors, including `ErrDrainIncomplete`, and another Shutdown call does not erase a prior forced-drain result. The optional `DrainObserver` reports connections drained, forced drains and messages unwritten at the cutoff (`AtomicObserver.RuntimeMetrics` exposes `connectionsDrained`, `drainForced`, `drainDiscarded`). This is a socket-write guarantee within the budget, not a client ACK or business-handler completion, so drain application business intake separately when handlers must publish final responses.

Distributed cleanup runs after the outbound drain, with up to 32 workers per shard and at most five seconds of broker work within the remaining shutdown context. Every captured session is detached from the gateway even after that budget expires. The shard owns cleanup for committed connections; the manager only cleans up registrations that never committed to a shard. Remote registry cleanup remains best-effort, with lease expiry as the outage fallback.

## Registry lookup and registration cost

Single-session `Resolve` uses Lua `HGET`, checks that field's lease and deletes only that field if expired; a missing session returns immediately. User-wide resolution still scans and prunes every field, because it returns every live session.

`Register` replaces a live session directly. A new admission below the physical hash limit also avoids a scan; when the hash is full, registration atomically prunes expired fields before enforcing capacity, and an expired same-ID field is removed first so it cannot bypass the limit. Live replacements keep their behavior when a configured limit has been lowered.

Expiry pruning is demand-driven: unrelated expired records can remain until user-wide resolution, capacity admission, direct lookup/removal or hash TTL expiry, and are never returned as live sessions. The hash stays bounded by the configured limit for new admissions, and replacing a field does not grow it. There is no per-user sorted-set index and no extra renewal write. The existing hash keys, JSON records and generation-fenced renew/remove remain compatible with older writers and need no migration.

Full-capacity rejection and user-wide resolution keep O(N) scan costs; the measured tradeoffs are in the [benchmark index](../BENCHMARKS.md).

## Room lookup and node index rollout

Every new Redis registry writer maintains the room member sorted set plus a room-node lease index and per-node member sets, in the same tenant hash slot. Join, renew, remove and leave update them atomically. A node's score is the maximum live member expiry, so removing one device or an older generation cannot remove another live device's node lease. All derived keys have lease-based TTLs.

The default compatibility reader aggregates distinct node IDs inside Redis and returns only those IDs. It still scans legacy memberships on the server, but the network response and Go decoding scale with hosting nodes.

Once every writer supports the index, enable the fast reader:

```go
registry := redisrouting.NewRegistry(client, namespace, redisrouting.WithRoomNodeIndex())
```

The fast reader prunes expired node scores and reads only node leases, never loading the member set. Before enabling it on an existing namespace: upgrade every writer, stop old writers, and wait for the longest old room lease to expire or for all live memberships to be refreshed by upgraded writers (an old writer can keep a legacy membership without updating its node lease). Keep compatibility reads while writers are mixed. To roll writers back, first disable indexed reads everywhere. No backfill or key-format rewrite is needed; the session hash format and legacy room members are preserved.

The index adds Redis writes and per-room/per-node metadata, so benchmark room cardinality, membership churn and renewal cost on a disposable Redis before enabling it. One tenant still shares one Redis Cluster slot.

## Business bridge

`websocket/integration/eventbus.New` declares `ws.command` and `ws.notification` before `Bus.Start`. A configured Router subscribes with the shared group `realtime-router`, and multiple instances compete in that group. Pass the existing EventBus driver's `WithEventLayoutTargeted` for each event topology; it controls subscriber retry layout, not gateway selection.

`HandlerConfig{Dispatch: core.Business}` publishes validated and authorized client messages through `ManagerConfig.CommandPublisher`. Identity comes from the connection, never from the client payload, and `Local` is the default dispatch. Once EventBus accepts a task, a client disconnect does not cancel it.

Custom business events use `bridge.Mapping` with an explicit mapper to a `bridge.Notification`. Mapping errors and invalid targets are permanent errors; unknown delivery and queue-full return errors so EventBus retries and dead-letters them; `Offline` is terminal success. The bridge never starts or closes the shared bus, and database atomicity and outbox/inbox behavior belong to the application. See the [cluster example](../../examples/websocket/cluster/README.md).

### Independent EventBus and delivery brokers

The bridge borrows an `eventbus.Bus`, while `routing.Router` uses a separate delivery transport. A Kafka EventBus can therefore feed Redis Pub/Sub or NATS Core delivery, with the Redis session/room registry still required. Kafka belongs to EventBus and needs no Kafka WebSocket backend. The cluster example exposes `-eventbus-driver` and `-delivery-driver`, and NATS delivery alone does not need JetStream.

`bridge.Config.PublicationDedupe` defaults to `bridge.DedupeRequired`. Built-in buses implement `eventbus.CapabilityProvider` for startup validation, and unsupported required dedupe returns `eventbus.ErrDedupeUnavailable`. A custom bus wrapper that hides that interface keeps publication-time validation.

For Kafka, explicitly choose `bridge.DedupeDisabled` and pass `kafkadriver.WithEventLayoutTargeted()` in `NotificationOptions` and applicable mappings. That omits producer dedupe reservations while keeping stable message IDs. Gateway dedupe is unchanged and stays bounded and process-local. Application handlers must tolerate duplicate publications, and durable business idempotency and outbox/inbox are separate concerns. The bridge never silently falls back after a failed deduplicated publication.

## Migration

1. Deploy the core fixes and watch the subscription, dispatch and queue counters.
2. Deploy gateway instances with unique incarnation IDs, the Redis registry and the chosen targeted transport; verify lease and broker readiness.
3. Deploy the shared realtime-router group and the business workers.
4. Cut producers over to the new APIs by application configuration, with one publication path per message. Route a test tenant first.
5. To roll back, return producers and gateway configuration to legacy mode together, draining outstanding work first to avoid duplicate or lost in-flight notifications.

Shard creation returns nil at capacity instead of silently choosing the default shard. Existing shards stay reachable at the limit, and the capacity count includes the default shard, so callers must handle the rejection.

For a realtime-oriented EventBus profile, the example uses batch size 64 with Redis `WithBlock(25*time.Millisecond)` or NATS `WithFetchTimeout(25*time.Millisecond)`. Shorter polls cost more idle broker work but avoid long waits while alternating fresh and retry lanes. Tune this alongside concurrency and prefetch; defaults meant for background work are not a realtime latency target.
