# Kafka Module

## Overview
The `kafka` module provides a robust, high-performance Apache Kafka client built on top of `github.com/twmb/franz-go`. It offers simplified abstractions for producing and consuming messages, topic administration, and graceful shutdown, without relying on CGO dependencies (unlike `confluent-kafka-go`).

## Key Structs & Configs
- `kafka.Config`: Central configuration for the client.
  - `Brokers`: List of Kafka broker addresses (e.g., `["localhost:9092"]`).
  - `ClientID`: Identifier for the client.
  - `ConsumerGroup`: The consumer group ID for this instance.
  - `Logger`: Uses the `go-common/logger` interface for unified logging.
- `kafka.Client`: The primary client wrapper managing producers, consumers, and admin operations.

## Best Practices
- **Client Initialization**: Always initialize the logger (`logger.SetDefault`) **before** calling `kafka.MustConnect(ctx, config)`.
- **Graceful Shutdown**: Intercept OS signals (SIGINT, SIGTERM) and wait on the context (`<-ctx.Done()`). Call `client.Flush(ctx)` before `client.Close()` when publication must be confirmed; `Close` is terminal and cancels active subscriptions. Join subscription goroutines before closing their handler dependencies.
- **Consumer Behavior**: Each `Subscribe`/`SubscribeBatch` call owns its own consumer and commits only successfully handled records. Delivery is at least once, so handlers must be idempotent. Use the [`eventbus` Kafka driver](../../eventbus/README.md) for durable task processing with managed retries and dead-letter handling.
- **Producing**: `Produce`/`ProduceJSON` wait for the broker acknowledgement; use `ProduceAsync` for fire-and-callback publishing. All are safe for concurrent use.
