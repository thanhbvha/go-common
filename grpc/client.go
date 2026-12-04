package grpc

import (
	"context"
	"crypto/tls"
	"errors"
	"strings"
	"time"

	"github.com/thanhbvha/go-common/v2/grpc/interceptors"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

// ClientConfig defines the configuration for the gRPC Client
type ClientConfig struct {
	Target          string
	EnableTelemetry bool
	// Credentials defaults to TLS with system roots and TLS 1.2 minimum.
	Credentials credentials.TransportCredentials
	// Insecure explicitly enables plaintext for local development or a trusted TLS proxy.
	Insecure bool
	// UnaryTimeout caps unary calls, including calls that have a longer deadline.
	// Zero leaves deadlines to the caller. Streams always use the caller's context.
	UnaryTimeout time.Duration
	// ServiceConfig is a default service config in JSON (load balancing, retry).
	// Empty keeps native behavior: pick_first, so a DNS name with several addresses
	// (such as a Kubernetes headless Service) uses only one backend. An invalid
	// document makes NewClient fail. See ServiceConfigRoundRobin.
	ServiceConfig string
	// MapErrors converts non-OK statuses to *xerrors.CustomError (code from the
	// server's ErrorInfo, HTTP status from the gRPC code) for unary calls and
	// stream operations. The original status stays reachable through errors.As and
	// status.Code. Off by default because it changes the error type callers see.
	MapErrors bool
	// KeepaliveTime pings an idle connection so dead peers and load balancer
	// timeouts are noticed; KeepaliveTimeout closes it when the ping goes unanswered.
	// Zero disables client keepalive. gRPC raises values below 10s to 10s. Servers
	// close connections that ping more often than their enforcement MinTime
	// (5 minutes by default), so keep KeepaliveTime at or above it unless the
	// server sets grpc.KeepaliveEnforcementPolicy.
	KeepaliveTime    time.Duration
	KeepaliveTimeout time.Duration
}

// ServiceConfigRoundRobin spreads calls over every address the resolver returns.
const ServiceConfigRoundRobin = `{"loadBalancingConfig":[{"round_robin":{}}]}`

// NewClient creates a lazy client connection with TLS by default and optional
// OpenTelemetry. Native options are appended last and may override configuration.
func NewClient(cfg ClientConfig, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	if strings.TrimSpace(cfg.Target) == "" {
		return nil, errors.New("grpc: target is required")
	}
	if cfg.UnaryTimeout < 0 || cfg.KeepaliveTime < 0 || cfg.KeepaliveTimeout < 0 || (cfg.Insecure && cfg.Credentials != nil) {
		return nil, errors.New("grpc: invalid timeout or conflicting transport credentials")
	}
	var appendOpts []grpc.DialOption

	creds := cfg.Credentials
	if cfg.Insecure {
		creds = insecure.NewCredentials()
	} else if creds == nil {
		creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
	}
	appendOpts = append(appendOpts, grpc.WithTransportCredentials(creds))
	// Listed first so it is outermost and also maps the timeout below.
	if cfg.MapErrors {
		appendOpts = append(appendOpts,
			grpc.WithChainUnaryInterceptor(interceptors.UnaryClientErrorHandler()),
			grpc.WithChainStreamInterceptor(interceptors.StreamClientErrorHandler()))
	}
	if cfg.UnaryTimeout > 0 {
		appendOpts = append(appendOpts, grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, callOpts ...grpc.CallOption) error {
			ctx, cancel := context.WithTimeout(ctx, cfg.UnaryTimeout)
			defer cancel()
			return invoker(ctx, method, req, reply, cc, callOpts...)
		}))
	}

	if cfg.ServiceConfig != "" {
		appendOpts = append(appendOpts, grpc.WithDefaultServiceConfig(cfg.ServiceConfig))
	}
	if cfg.KeepaliveTime > 0 {
		appendOpts = append(appendOpts, grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time: cfg.KeepaliveTime, Timeout: cfg.KeepaliveTimeout,
		}))
	}

	// 2. OpenTelemetry Interceptor
	if cfg.EnableTelemetry {
		appendOpts = append(appendOpts, grpc.WithStatsHandler(otelgrpc.NewClientHandler()))
	}

	// Connect
	return grpc.NewClient(cfg.Target, append(appendOpts, opts...)...)
}
