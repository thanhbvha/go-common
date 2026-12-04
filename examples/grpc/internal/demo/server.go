package demo

import (
	"context"
	"errors"
	"net"

	pb "github.com/thanhbvha/go-common/v2/examples/grpc/proto"
	common "github.com/thanhbvha/go-common/v2/grpc"
	"github.com/thanhbvha/go-common/v2/logger"
	"google.golang.org/grpc"
)

func newServer(o ServerOptions, token string) (*common.Server, error) {
	creds, err := transport(o.CommonOptions, o.Address, true)
	if err != nil {
		return nil, err
	}
	cfg := common.DefaultServerConfig()
	cfg.Credentials = creds
	cfg.EnableTelemetry = o.OTLPEndpoint != ""
	cfg.EnableReflection = o.Reflection
	cfg.ShutdownTimeout = o.ShutdownTimeout
	// Stricter than the 4 MiB default: the echo payload is tiny.
	cfg.MaxRecvMsgSize, cfg.MaxSendMsgSize = maxMessageBytes, maxMessageBytes
	srv := common.NewServer(cfg,
		grpc.ChainUnaryInterceptor(unaryAuth(token)),
		grpc.ChainStreamInterceptor(streamAuth(token)),
	)
	pb.RegisterEchoServiceServer(srv.Server, &echoService{demoErrors: o.DemoErrors})
	// Sets the server ("") and every registered service NOT_SERVING until ready.
	srv.SetReady(false)
	return srv, nil
}

// RunServer owns transport, readiness, telemetry and shutdown, independently of
// process-global graceful hooks. Business handlers live in service.go.
func RunServer(ctx context.Context, o ServerOptions) (result error) {
	token, err := sharedToken(o.Token)
	if err != nil {
		return err
	}
	srv, err := newServer(o, token)
	if err != nil {
		return err
	}
	// Reuse bounded, idempotent wrapper shutdown for startup failures too.
	defer combineCleanup(&result, func() error { return srv.Shutdown(context.Background()) })
	cleanup, err := initTelemetry(ctx, "grpc-example-server", o.CommonOptions)
	if err != nil {
		return err
	}
	defer combineCleanup(&result, cleanup)
	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", o.Address)
	if err != nil {
		return errors.New("gRPC listen failed")
	}
	readyCtx, stopReady := context.WithCancel(ctx)
	defer stopReady()
	go func() {
		if pause(readyCtx, o.ReadyDelay) != nil {
			return
		}
		// Replace this simulation with database/broker initialization as appropriate.
		srv.SetReady(true)
		logger.Info("gRPC dependencies ready")
	}()
	logger.Info("gRPC example listening", "address", lis.Addr().String(), "tls", !o.Insecure, "reflection", o.Reflection)
	if err := srv.ServeContext(ctx, lis); err != nil {
		return errors.New("gRPC serving failed or shutdown exceeded its deadline")
	}
	return nil
}
