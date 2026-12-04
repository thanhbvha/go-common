# Cache & Distributed Lock Module

## Overview
The `cache` module offers a unified interface `cache.Cache` for both high-performance local memory caching (via Ristretto) and distributed caching (via Redis). Additionally, it provides a Distributed Lock implementation using single-Redis token-checked ownership sessions.

## Run it
```bash
cd examples/cache
go run .                              # embedded Redis (miniredis), nothing to install
REDIS_ADDR=localhost:6379 go run .    # a real Redis
```
Everything runs by default. Without `REDIS_ADDR` the Redis sections use an in-process
miniredis. With it, the example only touches keys under names it generates and removes
them at the end, but **point it at a disposable Redis, never a production database**.
`go run main.go` works too: the example is a single file.

| Section | Shows |
|---|---|
| 1. Memory cache | `NewMemoryCache`, `MemoryOptions`, TTL, `ErrNotFound`, `Delete`, `Clear`, `Metrics`, terminal `Close` / `ErrClosed`, bad capacity |
| 2. Redis cache | Required namespace, same key in two namespaces, TTL, `Clear` scoped to one namespace (other namespaces and unrelated keys survive), borrowed client |
| 3. JSON helpers | `SetJSON`, `GetJSON`, `GetOrSetJSON` (hit, miss, undecodable entry replaced, fetch error not cached) |
| 4. Two levels | A read-through L1 memory + L2 Redis built by hand (the package does not coordinate levels) |
| 5. Distributed lock | `NewRedisLock` + `NewSession`, contention, owner-only `Release`/`Extend`, `ErrLockSessionUsed`, `ErrLeaseLost`, TTL expiry |
| 6. Concurrent misses | 20 goroutines miss one key: 20 `fetch` calls unguarded, 1 with a per-key guard |

## Key Interfaces & Structs
- `cache.Cache`: The main interface featuring `Set`, `Get`, `Delete`, `Clear` and `Close`.
- `cache.NewMemoryCache(maxCostBytes, ...MemoryOptions)`: Initializes an in-memory cache using Ristretto.
- `cache.NewRedisCache(redisClient, namespace)`: Initializes a namespaced remote cache using go-redis and returns a cache plus error.
- `cache.DistributedLock`: Interface for distributed locks (`Acquire`, `Extend`, `Release`); `cache.RedisLock` implements it.
- `cache.GetJSON`, `cache.SetJSON`, `cache.GetOrSetJSON`: JSON helpers that work on any `Cache`.

## Best Practices
- **Local vs Remote**: Use `MemoryCache` for data that changes rarely and is local to the instance (e.g., app configs). Use `RedisCache` for distributed state (e.g., user sessions).
- **Ristretto is asynchronous**: a successful `Set` is an admission request, not a durable write. It may be dropped by policy and is readable shortly after, so do not read your own write immediately and do not treat the local cache as storage. The example polls instead of sleeping a fixed time.
- **Redis clients are borrowed**: `RedisCache.Close()` does nothing. Close the Redis client yourself, once, at shutdown.
- **`Clear`**: scoped to one namespace, never `FLUSHDB`. It is best effort (racing writes can survive) and `SCAN` walks the whole keyspace, so its cost grows with the Redis database.
- **Two levels**: the package does not invalidate L1 when L2 changes. Keep L1 TTLs short.
- **Cache-aside**: `GetOrSetJSON` treats a wrapped `ErrNotFound` or an undecodable cached value as a miss, and returns other cache errors without calling `fetch`. Concurrent misses each call `fetch`; guard hot keys yourself (`golang.org/x/sync/singleflight`).
- **Distributed Locks**:
  - Always give `Acquire` a TTL (at least 1ms) to avoid permanent deadlocks if the worker crashes.
  - Create one `NewSession()` per execution. A session can acquire a given key only once, so stale work cannot reuse a later owner's lease.
  - `Release`/`Extend` check the token atomically with a Lua script. Always call `Release()` after processing, and stop work if `Extend` returns `false` or `Release` returns `ErrLeaseLost`.
  - A single Redis lease does not fence running work and is not consensus; make business writes idempotent.
