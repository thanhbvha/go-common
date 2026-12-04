// Package grpc provides gRPC server and client wrappers with mandatory panic
// recovery, error mapping (xerrors to status codes, and back with
// ClientConfig.MapErrors), payload-free logging, optional OpenTelemetry, health
// with explicit readiness (Server.SetReady), bounded resource limits and bounded
// graceful shutdown. Start from DefaultServerConfig and see the examples in this
// package and examples/grpc for a runnable server and client.
package grpc
