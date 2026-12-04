// Package interceptors provides gRPC interceptors: server panic recovery, error
// mapping and payload-free logging, and the client-side inverse of the error
// mapping (UnaryClientErrorHandler, StreamClientErrorHandler). They are wired by
// grpc.NewServer and grpc.NewClient; use them directly only with a native server.
package interceptors
