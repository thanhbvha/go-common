// Package nethttp adapts net/http servers to foundation components.
// Gin and Echo engines can be supplied as the server Handler because both
// implement http.Handler.
package nethttp

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/thanhbvha/go-common/v2/foundation"
	"github.com/thanhbvha/go-common/v2/foundation/internal/listen"
)

type settings struct{ allowUnsafeTimeouts bool }

// Option customizes net/http adapter validation.
type Option func(*settings)

// AllowUnsafeTimeouts permits a server without an effective header read
// timeout. Use only when an upstream proxy enforces an equivalent limit or the
// application has a documented transport-specific requirement.
func AllowUnsafeTimeouts() Option {
	return func(settings *settings) { settings.allowUnsafeTimeouts = true }
}

// Component manages listener creation, serving, and graceful shutdown for server.
// server.Addr must be set; when it uses port 0, Start replaces it with the bound
// listener address.
// A non-nil server.TLSConfig enables HTTPS and must provide certificates,
// GetCertificate, or GetConfigForClient. A nil TLSConfig serves plain HTTP.
func Component(name string, server *http.Server, options ...Option) foundation.Component {
	config := settings{}
	for _, option := range options {
		if option != nil {
			option(&config)
		}
	}
	var holder listen.Holder
	return foundation.Component{
		Name: name,
		Start: func(ctx context.Context) error {
			if server == nil {
				return errors.New("foundation/nethttp: server must not be nil")
			}
			if server.Addr == "" {
				return errors.New("foundation/nethttp: server address is required")
			}
			if server.Handler == nil {
				return errors.New("foundation/nethttp: server handler is required; DefaultServeMux is not allowed")
			}
			hasHeaderTimeout := server.ReadHeaderTimeout > 0 ||
				(server.ReadHeaderTimeout == 0 && server.ReadTimeout > 0)
			if !config.allowUnsafeTimeouts && !hasHeaderTimeout {
				return errors.New("foundation/nethttp: positive ReadHeaderTimeout or ReadTimeout is required")
			}
			if tlsConfig := server.TLSConfig; tlsConfig != nil &&
				len(tlsConfig.Certificates) == 0 && tlsConfig.GetCertificate == nil && tlsConfig.GetConfigForClient == nil {
				return errors.New("foundation/nethttp: TLSConfig requires certificates, GetCertificate, or GetConfigForClient")
			}
			bound, err := listen.Listen(ctx, server.Addr)
			if err != nil {
				return fmt.Errorf("foundation/nethttp: listen on %s: %w", server.Addr, err)
			}
			holder.L = bound
			server.Addr = bound.Addr().String()
			return nil
		},
		Run: func(ctx context.Context) error {
			if holder.L == nil {
				return errors.New("foundation/nethttp: server was not started")
			}
			var err error
			if server.TLSConfig != nil {
				err = server.ServeTLS(holder.L, "", "")
			} else {
				err = server.Serve(holder.L)
			}
			return listen.Result(ctx, err, http.ErrServerClosed)
		},
		Stop: func(ctx context.Context) error {
			if server == nil {
				return nil
			}
			err := server.Shutdown(ctx)
			if err != nil && ctx.Err() != nil {
				// Shutdown only stops waiting at the deadline; drop connections still
				// serving. Hijacked connections (WebSocket) are not covered by Close.
				err = errors.Join(err, server.Close())
			}
			return errors.Join(err, holder.Close())
		},
	}
}
