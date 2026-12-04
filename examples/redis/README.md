# Redis Module

## Overview
The `redis` module provides a thread-safe, high-performance wrapper around `go-redis/v9`. It supports Single, Sentinel, and Cluster modes natively.

## Covered Examples
This module includes three independent handler functions demonstrating different topologies:
1. `RunSingleNodeExample()`: Standard configuration for a standalone Redis instance.
2. `RunClusterModeExample()`: Configuration for a Redis Cluster setup (requires multiple seed nodes).
3. `RunSentinelModeExample()`: Configuration for High Availability using Redis Sentinel (requires Sentinel endpoints and a Master name).

## Key Structs & Configs
- `redis.Config`: Defines how to connect.
  - `Mode`: Constants like `redis.ModeSingle`, `redis.ModeSentinel`, `redis.ModeCluster`.
  - `Host`, `Port`, `Password`: For single instances.
  - `ClusterAddrs`: Array of seed addresses for Cluster mode.
  - `SentinelAddrs`, `MasterName`: For Sentinel mode.
  - `MaxConnRetries`: Ensures the application doesn't panic on transient connection issues.

## Best Practices
- **Initialization**: Use `redis.New(cfg)` and then `err := client.Connect(ctx)`. Avoid using `redis.MustConnect()` in production APIs to prevent panic on boot if Redis is temporarily unreachable.
- **Global Instance**: `redis.SetDefault(client)` is optional; prefer passing the client explicitly (as `cache` and `ratelimit` require). The EventBus Redis driver can fall back to `redis.Default()`.
- **Graceful Shutdown**: Call `client.Close()` (or `redis.Close()` for the default) at shutdown, after stopping the work that uses it. It stops the health checker and closes the pool; `Close` is terminal.
