package grpc_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"time"

	common "github.com/thanhbvha/go-common/v2/grpc"
	"github.com/thanhbvha/go-common/v2/xerrors"
	native "google.golang.org/grpc"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

// exampleConn serves srv on an in-memory listener and returns a connected client.
// It keeps these examples self-contained; a real service calls srv.ListenAndServe
// (or ServeContext with its own listener) and clients dial a network address.
func exampleConn(srv *common.Server, cfg common.ClientConfig) (*native.ClientConn, func()) {
	lis := bufconn.Listen(1 << 20)
	go func() { _ = srv.ServeContext(context.Background(), lis) }()
	cfg.Target, cfg.Insecure = "passthrough:///example", true
	conn, err := common.NewClient(cfg, native.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }))
	if err != nil {
		panic(err)
	}
	return conn, func() { conn.Close(); srv.Stop() }
}

// A server from DefaultServerConfig has recovery, error mapping, logging, health
// and bounded resource limits. Register generated services before serving.
func ExampleNewServer() {
	cfg := common.DefaultServerConfig()
	cfg.EnableLogger, cfg.EnableTelemetry = false, false // keep the example output quiet
	srv := common.NewServer(cfg)
	// Real services register here: pb.RegisterOrdersServer(srv.Server, orders)
	srv.SetReady(true) // after databases, brokers and caches are initialized

	conn, closeAll := exampleConn(srv, common.ClientConfig{UnaryTimeout: time.Second})
	defer closeAll()
	resp, err := healthpb.NewHealthClient(conn).Check(context.Background(), &healthpb.HealthCheckRequest{})
	fmt.Println(resp.GetStatus(), err)
	// Output: SERVING <nil>
}

// DefaultServerConfig returns bounded limits; copy it, then tune for the workload.
func ExampleDefaultServerConfig() {
	cfg := common.DefaultServerConfig()
	cfg.MaxRecvMsgSize = 1 << 20 // this API only receives small requests
	fmt.Println(cfg.MaxRecvMsgSize>>20, "MiB in,", cfg.MaxSendMsgSize>>20, "MiB out,",
		cfg.MaxConcurrentStreams, "streams per connection,", cfg.ConnectionTimeout, "handshake")
	// Output: 1 MiB in, 4 MiB out, 128 streams per connection, 10s handshake
}

// A server starts NOT_SERVING. SetReady flips the server and every registered
// service; use Health.SetServingStatus for finer per-service readiness.
func ExampleServer_SetReady() {
	srv := common.NewServer(common.ServerConfig{EnableHealth: true})
	defer srv.Stop()
	show := func() {
		resp, _ := srv.Health.Check(context.Background(), &healthpb.HealthCheckRequest{})
		fmt.Println(resp.Status)
	}
	show()
	srv.SetReady(true)
	show()
	srv.SetReady(false) // e.g. while a dependency is down
	show()
	// Output:
	// NOT_SERVING
	// SERVING
	// NOT_SERVING
}

// MapErrors turns a status into *xerrors.CustomError: the server's code comes back
// as Code, and the original status stays reachable through status.Code.
func ExampleClientConfig_mapErrors() {
	srv := common.NewServer(common.ServerConfig{EnableHealth: true},
		native.ChainUnaryInterceptor(func(context.Context, any, *native.UnaryServerInfo, native.UnaryHandler) (any, error) {
			return nil, xerrors.New("USER_NOT_FOUND", "no such user", 404)
		}))
	conn, closeAll := exampleConn(srv, common.ClientConfig{MapErrors: true})
	defer closeAll()

	_, err := healthpb.NewHealthClient(conn).Check(context.Background(), &healthpb.HealthCheckRequest{})
	var custom *xerrors.CustomError
	fmt.Println(errors.As(err, &custom), custom.Code, custom.HTTPStatus, status.Code(err))
	fmt.Println(errors.Is(err, xerrors.New("USER_NOT_FOUND", "", 0)))
	// Output:
	// true USER_NOT_FOUND 404 NotFound
	// true
}

// ServiceConfig is validated when the client is created. Use round_robin when the
// target name resolves to several addresses, such as a Kubernetes headless Service.
func ExampleClientConfig_serviceConfig() {
	target := "dns:///orders.internal:443"
	_, err := common.NewClient(common.ClientConfig{Target: target, ServiceConfig: `{"loadBalancingConfig":`})
	fmt.Println("malformed rejected:", err != nil)

	conn, err := common.NewClient(common.ClientConfig{
		Target:           target,
		ServiceConfig:    common.ServiceConfigRoundRobin,
		KeepaliveTime:    5 * time.Minute, // at or above the server's enforcement MinTime
		KeepaliveTimeout: 20 * time.Second,
	})
	fmt.Println("valid:", err)
	if err == nil {
		conn.Close()
	}
	// Output:
	// malformed rejected: true
	// valid: <nil>
}
