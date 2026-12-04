package grpc

import (
	"sync"
	"time"

	"github.com/thanhbvha/go-common/v2/grpc/interceptors"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc/filters"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"
)

// ServerConfig defines the configuration for the gRPC Server
type ServerConfig struct {
	Port             int
	EnableTelemetry  bool
	EnableLogger     bool
	EnableHealth     bool
	EnableReflection bool
	// Credentials enables TLS/mTLS. Nil allows plaintext for proxy-terminated deployments.
	Credentials credentials.TransportCredentials
	// Address overrides Port, e.g. "127.0.0.1:50051".
	Address string
	// ShutdownTimeout defaults to 30 seconds when non-positive.
	ShutdownTimeout time.Duration

	// Resource limits. A non-positive value keeps the native gRPC default, which is
	// unbounded for sends, streams and idle time; DefaultServerConfig sets bounds.
	// Native options passed to NewServer are applied afterwards and override these.

	// MaxRecvMsgSize and MaxSendMsgSize are in bytes, per message.
	MaxRecvMsgSize int
	MaxSendMsgSize int
	// MaxConcurrentStreams is per connection, not a global rate limit.
	MaxConcurrentStreams uint32
	// MaxHeaderListSize is in bytes.
	MaxHeaderListSize uint32
	// ConnectionTimeout bounds the transport/TLS handshake of a new connection.
	ConnectionTimeout time.Duration
	// MaxConnectionIdle closes connections with no active RPC after this long.
	MaxConnectionIdle time.Duration
	// KeepaliveTime pings an idle connection; KeepaliveTimeout closes it when the
	// peer does not answer, so half-open connections cannot hold streams forever.
	KeepaliveTime    time.Duration
	KeepaliveTimeout time.Duration
}

// DefaultServerConfig returns a fresh config with sensible defaults. Each call
// is independent, so callers can modify the result without affecting others.
// Message limits are 4 MiB each way; raise them for larger payloads.
func DefaultServerConfig() ServerConfig {
	return ServerConfig{
		Port:            50051,
		EnableTelemetry: true,
		EnableLogger:    true,
		EnableHealth:    true,

		MaxRecvMsgSize:       4 << 20,
		MaxSendMsgSize:       4 << 20,
		MaxConcurrentStreams: 128,
		MaxHeaderListSize:    16 << 10,
		ConnectionTimeout:    10 * time.Second,
		KeepaliveTime:        5 * time.Minute,
		KeepaliveTimeout:     20 * time.Second,
	}
}

// Server wraps the native grpc.Server with built-in ecosystem middlewares
type Server struct {
	*grpc.Server
	config ServerConfig
	// Health is available when EnableHealth is set. Applications own readiness.
	Health          *health.Server
	shutdownOnce    sync.Once
	forceOnce       sync.Once
	shutdownStarted chan struct{}
	shutdownDone    chan struct{}
	shutdownForced  chan struct{}
	shutdownMu      sync.Mutex
	shutdownErr     error
}

// SetReady marks the server and every registered service SERVING (true) or
// NOT_SERVING (false). Call it once dependencies are initialized, and with false
// before maintenance. It reads GetServiceInfo, so register services first; a service
// registered later stays at its own status. It is a no-op when EnableHealth is false.
// After Shutdown begins the health server ignores every change and stays NOT_SERVING.
// Use Health.SetServingStatus directly for finer, per-service readiness.
func (s *Server) SetReady(ready bool) {
	if s.Health == nil {
		return
	}
	st := grpc_health_v1.HealthCheckResponse_NOT_SERVING
	if ready {
		st = grpc_health_v1.HealthCheckResponse_SERVING
	}
	s.Health.SetServingStatus("", st)
	for name := range s.GetServiceInfo() {
		// Health itself and reflection are infrastructure, not application readiness.
		if name != grpc_health_v1.Health_ServiceDesc.ServiceName && name != "grpc.reflection.v1.ServerReflection" && name != "grpc.reflection.v1alpha.ServerReflection" {
			s.Health.SetServingStatus(name, st)
		}
	}
}

// limitOptions turns the positive limits of cfg into native options.
func limitOptions(cfg ServerConfig) []grpc.ServerOption {
	var opts []grpc.ServerOption
	if cfg.MaxRecvMsgSize > 0 {
		opts = append(opts, grpc.MaxRecvMsgSize(cfg.MaxRecvMsgSize))
	}
	if cfg.MaxSendMsgSize > 0 {
		opts = append(opts, grpc.MaxSendMsgSize(cfg.MaxSendMsgSize))
	}
	if cfg.MaxConcurrentStreams > 0 {
		opts = append(opts, grpc.MaxConcurrentStreams(cfg.MaxConcurrentStreams))
	}
	if cfg.MaxHeaderListSize > 0 {
		opts = append(opts, grpc.MaxHeaderListSize(cfg.MaxHeaderListSize))
	}
	if cfg.ConnectionTimeout > 0 {
		opts = append(opts, grpc.ConnectionTimeout(cfg.ConnectionTimeout))
	}
	// Zero fields keep the native keepalive default, so one option covers all three.
	if cfg.MaxConnectionIdle > 0 || cfg.KeepaliveTime > 0 || cfg.KeepaliveTimeout > 0 {
		opts = append(opts, grpc.KeepaliveParams(keepalive.ServerParameters{
			MaxConnectionIdle: max(cfg.MaxConnectionIdle, 0),
			Time:              max(cfg.KeepaliveTime, 0),
			Timeout:           max(cfg.KeepaliveTimeout, 0),
		}))
	}
	return opts
}

// NewServer creates a server with unary and streaming middleware. Native options
// are appended last. Prefer ChainUnaryInterceptor/ChainStreamInterceptor for
// application interceptors so recovery and error mapping enclose them.
func NewServer(cfg ServerConfig, options ...grpc.ServerOption) *Server {
	var opts []grpc.ServerOption
	var unaryInterceptors []grpc.UnaryServerInterceptor
	var streamInterceptors []grpc.StreamServerInterceptor

	// 1. Recovery Interceptor (First to catch panics in subsequent interceptors).
	// Mandatory: an unrecovered handler panic kills the whole process.
	unaryInterceptors = append(unaryInterceptors, interceptors.UnaryServerRecovery())
	streamInterceptors = append(streamInterceptors, interceptors.StreamServerRecovery())

	// 2. Logger Interceptor
	if cfg.EnableLogger {
		unaryInterceptors = append(unaryInterceptors, interceptors.UnaryServerLogger())
		streamInterceptors = append(streamInterceptors, interceptors.StreamServerLogger())
	}

	// 3. Error Handler Interceptor (Translates xerrors)
	unaryInterceptors = append(unaryInterceptors, interceptors.UnaryServerErrorHandler())
	streamInterceptors = append(streamInterceptors, interceptors.StreamServerErrorHandler())

	// Combine Unary Interceptors
	opts = append(opts, grpc.ChainUnaryInterceptor(unaryInterceptors...))
	opts = append(opts, grpc.ChainStreamInterceptor(streamInterceptors...))
	if cfg.Credentials != nil {
		opts = append(opts, grpc.Creds(cfg.Credentials))
	}
	opts = append(opts, limitOptions(cfg)...)

	// 4. Telemetry Interceptor
	if cfg.EnableTelemetry {
		// Health probes would otherwise create one span each.
		opts = append(opts, grpc.StatsHandler(otelgrpc.NewServerHandler(otelgrpc.WithFilter(filters.Not(filters.HealthCheck())))))
	}

	srv := grpc.NewServer(append(opts, options...)...)
	var healthcheck *health.Server

	// 5. Enable Health Check Protocol
	if cfg.EnableHealth {
		healthcheck = health.NewServer()
		grpc_health_v1.RegisterHealthServer(srv, healthcheck)
		// Readiness is application-owned; bootstrap must mark dependencies ready.
		healthcheck.SetServingStatus("", grpc_health_v1.HealthCheckResponse_NOT_SERVING)
	}

	// 6. Enable Server Reflection for easier debugging (e.g. grpcurl, Postman)
	if cfg.EnableReflection {
		reflection.Register(srv)
	}

	return &Server{
		Server:          srv,
		config:          cfg,
		Health:          healthcheck,
		shutdownStarted: make(chan struct{}),
		shutdownDone:    make(chan struct{}),
		shutdownForced:  make(chan struct{}),
	}
}
