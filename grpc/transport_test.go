package grpc_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"math/big"
	"net"
	"sync/atomic"
	"testing"
	"time"

	common "github.com/thanhbvha/go-common/v2/grpc"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	native "google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/emptypb"
)

// pingDesc is a minimal non-health service so telemetry tests have a business RPC.
var pingDesc = native.ServiceDesc{
	ServiceName: "test.Pinger",
	HandlerType: (*any)(nil),
	Methods: []native.MethodDesc{{MethodName: "Ping", Handler: func(srv any, ctx context.Context, dec func(any) error, interceptor native.UnaryServerInterceptor) (any, error) {
		in := new(emptypb.Empty)
		if err := dec(in); err != nil {
			return nil, err
		}
		handler := func(context.Context, any) (any, error) { return &emptypb.Empty{}, nil }
		if interceptor == nil {
			return handler(ctx, in)
		}
		// Generated code runs the server's interceptor chain here; do the same.
		return interceptor(ctx, in, &native.UnaryServerInfo{Server: srv, FullMethod: "/test.Pinger/Ping"}, handler)
	}}},
}

// backendCounts starts two servers behind one manual resolver and returns how many
// Ping calls each received after n calls made with cfg.
func backendCounts(t *testing.T, cfg common.ClientConfig, n int) [2]int64 {
	t.Helper()
	var counts [2]atomic.Int64
	listeners := map[string]*bufconn.Listener{"a": bufconn.Listen(1 << 20), "b": bufconn.Listen(1 << 20)}
	var addrs []resolver.Address
	for i, name := range []string{"a", "b"} {
		srv := common.NewServer(common.ServerConfig{}, native.ChainUnaryInterceptor(
			func(ctx context.Context, req any, _ *native.UnaryServerInfo, next native.UnaryHandler) (any, error) {
				counts[i].Add(1)
				return next(ctx, req)
			}))
		srv.RegisterService(&pingDesc, struct{}{})
		// srv.Serve() is the wrapper's no-argument variant; use the native one here.
		go srv.Server.Serve(listeners[name])
		t.Cleanup(srv.Stop)
		addrs = append(addrs, resolver.Address{Addr: name})
	}
	builder := manual.NewBuilderWithScheme("test")
	builder.InitialState(resolver.State{Addresses: addrs})
	cfg.Target = "test:///backends"
	cfg.Insecure = true
	conn, err := common.NewClient(cfg,
		native.WithResolvers(builder),
		native.WithContextDialer(func(_ context.Context, addr string) (net.Conn, error) { return listeners[addr].Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for i := 0; i < n; i++ {
		if err := conn.Invoke(ctx, "/test.Pinger/Ping", &emptypb.Empty{}, &emptypb.Empty{}, native.WaitForReady(true)); err != nil {
			t.Fatalf("call %d: %v", i, err)
		}
	}
	return [2]int64{counts[0].Load(), counts[1].Load()}
}

func TestClientLoadBalancing(t *testing.T) {
	// Native default is pick_first: one backend takes every call.
	if got := backendCounts(t, common.ClientConfig{}, 20); got[0]+got[1] != 20 || (got[0] != 0 && got[1] != 0) {
		t.Fatalf("default should use a single backend, got %v", got)
	}
	got := backendCounts(t, common.ClientConfig{ServiceConfig: common.ServiceConfigRoundRobin}, 20)
	if got[0] == 0 || got[1] == 0 {
		t.Fatalf("round_robin should use both backends, got %v", got)
	}
}

func TestClientConfigValidation(t *testing.T) {
	for name, cfg := range map[string]common.ClientConfig{
		"bad service config": {Target: "x", Insecure: true, ServiceConfig: `{"loadBalancingConfig":`},
		"negative keepalive": {Target: "x", Insecure: true, KeepaliveTime: -time.Second},
		"negative timeout":   {Target: "x", Insecure: true, KeepaliveTime: time.Minute, KeepaliveTimeout: -time.Second},
	} {
		if conn, err := common.NewClient(cfg); err == nil {
			conn.Close()
			t.Errorf("%s: accepted", name)
		}
	}
	conn, err := common.NewClient(common.ClientConfig{Target: "x", Insecure: true, KeepaliveTime: 5 * time.Minute, KeepaliveTimeout: 20 * time.Second, ServiceConfig: common.ServiceConfigRoundRobin})
	if err != nil {
		t.Fatalf("valid keepalive/service config rejected: %v", err)
	}
	conn.Close()
}

func TestListenAndServeByAddress(t *testing.T) {
	// Reserve a free port, then release it for the server to bind.
	probe, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := probe.Addr().String()
	probe.Close()

	srv := common.NewServer(common.ServerConfig{Address: addr, EnableHealth: true, ShutdownTimeout: time.Second})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe(ctx) }()

	conn, err := common.NewClient(common.ClientConfig{Target: addr, Insecure: true})
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rpcCtx, stop := context.WithTimeout(ctx, 5*time.Second)
	defer stop()
	// WaitForReady covers the short window before the goroutine has bound the port.
	if _, err := healthpb.NewHealthClient(conn).Check(rpcCtx, &healthpb.HealthCheckRequest{}, native.WaitForReady(true)); err != nil {
		t.Fatalf("serve by Address: %v", err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("clean shutdown returned %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("ListenAndServe did not return after cancel")
	}
}

func TestTelemetrySpansSkipHealthProbes(t *testing.T) {
	recorder := tracetest.NewSpanRecorder()
	previous := otel.GetTracerProvider()
	otel.SetTracerProvider(sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder)))
	t.Cleanup(func() { otel.SetTracerProvider(previous) })

	// The handler reads the global provider in NewServer, so it is set above first.
	lis := bufconn.Listen(1 << 20)
	srv := common.NewServer(common.ServerConfig{EnableTelemetry: true, EnableHealth: true})
	srv.RegisterService(&pingDesc, struct{}{})
	done := make(chan error, 1)
	go func() { done <- srv.ServeContext(t.Context(), lis) }()
	conn, err := common.NewClient(common.ClientConfig{Target: "passthrough:///bufnet", Insecure: true},
		native.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	t.Cleanup(func() { srv.Stop(); <-done })

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatal(err)
	}
	if err := conn.Invoke(ctx, "/test.Pinger/Ping", &emptypb.Empty{}, &emptypb.Empty{}); err != nil {
		t.Fatal(err)
	}
	// The server span ends after the response is sent, so wait for it.
	deadline := time.Now().Add(3 * time.Second)
	for len(recorder.Ended()) == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	spans := recorder.Ended()
	if len(spans) != 1 || spans[0].Name() != "test.Pinger/Ping" {
		names := make([]string, len(spans))
		for i, s := range spans {
			names[i] = s.Name()
		}
		t.Fatalf("want only the business span, got %v", names)
	}
}

// testPKI issues a CA, a server leaf for "bufnet" and a client leaf.
type testPKI struct {
	pool           *x509.CertPool
	server, client tls.Certificate
}

func newPKI(t *testing.T) testPKI {
	t.Helper()
	newKey := func() *ecdsa.PrivateKey {
		k, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		return k
	}
	caKey := newKey()
	caTemplate := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test-ca"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	caDER, err := x509.CreateCertificate(rand.Reader, caTemplate, caTemplate, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	leaf := func(serial int64, usage x509.ExtKeyUsage) tls.Certificate {
		key := newKey()
		template := &x509.Certificate{SerialNumber: big.NewInt(serial), Subject: pkix.Name{CommonName: "bufnet"}, DNSNames: []string{"bufnet"}, NotBefore: time.Now().Add(-time.Minute), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{usage}}
		der, err := x509.CreateCertificate(rand.Reader, template, ca, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
	}
	pool := x509.NewCertPool()
	pool.AddCert(ca)
	return testPKI{pool: pool, server: leaf(2, x509.ExtKeyUsageServerAuth), client: leaf(3, x509.ExtKeyUsageClientAuth)}
}

func TestMutualTLS(t *testing.T) {
	pki := newPKI(t)
	serverCreds := credentials.NewTLS(&tls.Config{
		MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pki.server},
		ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: pki.pool,
	})
	cfg := common.ServerConfig{EnableHealth: true, Credentials: serverCreds}
	clientTLS := func(certs ...tls.Certificate) credentials.TransportCredentials {
		return credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12, RootCAs: pki.pool, ServerName: "bufnet", Certificates: certs})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, withCert := start(t, cfg, common.ClientConfig{Credentials: clientTLS(pki.client)})
	if _, err := withCert.Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatalf("client with a CA-signed certificate: %v", err)
	}
	// TLS 1.3 reports the rejected client certificate on the first RPC, not at dial.
	_, noCert := start(t, cfg, common.ClientConfig{Credentials: clientTLS()})
	if _, err := noCert.Check(ctx, &healthpb.HealthCheckRequest{}); err == nil {
		t.Fatal("server accepted a client without a certificate")
	}
	// A certificate from an unrelated CA must be rejected too.
	rogue := newPKI(t)
	_, wrongCA := start(t, cfg, common.ClientConfig{Credentials: clientTLS(rogue.client)})
	if _, err := wrongCA.Check(ctx, &healthpb.HealthCheckRequest{}); err == nil {
		t.Fatal("server accepted a certificate from an untrusted CA")
	}
}
