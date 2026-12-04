// Package grpc adapts gRPC servers to foundation components.
package grpc

import (
	"context"
	"errors"
	"fmt"

	"github.com/thanhbvha/go-common/v2/foundation"
	"github.com/thanhbvha/go-common/v2/foundation/internal/listen"
	grpcframework "google.golang.org/grpc"
)

// Component manages listener creation, serving, and graceful shutdown for server.
func Component(name, address string, server *grpcframework.Server) foundation.Component {
	return ComponentWithShutdown(name, address, server, nil)
}

// ComponentWithShutdown uses an application's shutdown callback instead of the
// native stop policy. For go-common/grpc pass srv.Server and srv.Shutdown so
// health status, drain timeout and terminal failures stay with the wrapper.
// A nil callback preserves Component's native GracefulStop/Stop behavior.
func ComponentWithShutdown(name, address string, server *grpcframework.Server, shutdown func(context.Context) error) foundation.Component {
	var holder listen.Holder
	return foundation.Component{
		Name: name,
		Start: func(ctx context.Context) error {
			if server == nil {
				return errors.New("foundation/grpc: server must not be nil")
			}
			if address == "" {
				return errors.New("foundation/grpc: address is required")
			}
			bound, err := listen.Listen(ctx, address)
			if err != nil {
				return fmt.Errorf("foundation/grpc: listen on %s: %w", address, err)
			}
			holder.L = bound
			return nil
		},
		Run: func(ctx context.Context) error {
			if holder.L == nil {
				return errors.New("foundation/grpc: server was not started")
			}
			return listen.Result(ctx, server.Serve(holder.L), grpcframework.ErrServerStopped)
		},
		Stop: func(ctx context.Context) error {
			if server == nil {
				return nil
			}
			if shutdown != nil {
				return errors.Join(shutdown(ctx), holder.Close())
			}
			done := make(chan struct{})
			go func() {
				server.GracefulStop()
				close(done)
			}()
			select {
			case <-done:
				return holder.Close()
			case <-ctx.Done():
				server.Stop()
				return errors.Join(ctx.Err(), holder.Close())
			}
		},
	}
}
