# NATS & JetStream Module

## Overview
The `nats` module provides a wrapper around `nats.go`. It supports standard Core NATS (Pub/Sub) and advanced JetStream features including Consumer Groups, Key-Value Stores, and structured JSON messaging.

## Covered Features
This example file contains 5 independent functions demonstrating different NATS features:
- `RunPubSubExample()`: Basic Publish and Subscribe (Core NATS).
- `RunJetStreamExample()`: Persistent messaging (JetStream).
- `RunConsumerGroupExample()`: Load balancing messages across multiple workers.
- `RunKVStoreExample()`: Distributed Key-Value store using JetStream.
- `RunJSONHelpersExample()`: Utilities for automatically marshaling/unmarshaling JSON payloads.

## Best Practices
- **Initialization**: Initialize using `cfg := nats.DefaultConfig()` and `client := nats.MustConnect(ctx, cfg)`.
- **JetStream context**: All JetStream functions (like `AddStream`, `JSPublish`, `PullSubscribe`) are natively attached to the `nats.Client` wrapper. You do not need to call `.JetStream()` manually.
- **Graceful Shutdown**: Prefer `client.Drain(ctx)` from the application lifecycle: it rejects new operations, waits for subscriber callbacks and publishers, then closes the connection. `client.Close()` drains with `Config.DrainTimeout` (30s by default).
