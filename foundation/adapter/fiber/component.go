// Package fiber adapts Fiber applications to foundation components.
package fiber

import (
	"context"
	"errors"
	"fmt"

	fiberframework "github.com/gofiber/fiber/v2"
	"github.com/thanhbvha/go-common/v2/foundation"
	"github.com/thanhbvha/go-common/v2/foundation/internal/listen"
)

type settings struct{ allowUnsafeTimeouts bool }

// Option customizes Fiber adapter validation.
type Option func(*settings)

// AllowUnsafeTimeouts permits a Fiber app with no ReadTimeout. Use only when an
// upstream proxy enforces an equivalent connection limit.
func AllowUnsafeTimeouts() Option {
	return func(settings *settings) { settings.allowUnsafeTimeouts = true }
}

// Component manages listener creation, serving, and graceful shutdown for app.
func Component(name, address string, app *fiberframework.App, options ...Option) foundation.Component {
	config := settings{}
	for _, option := range options {
		if option != nil {
			option(&config)
		}
	}
	var holder listen.Holder
	var tracker *listen.Tracker
	return foundation.Component{
		Name: name,
		Start: func(ctx context.Context) error {
			if app == nil {
				return errors.New("foundation/fiber: app must not be nil")
			}
			if address == "" {
				return errors.New("foundation/fiber: address is required")
			}
			if !config.allowUnsafeTimeouts && app.Config().ReadTimeout <= 0 {
				return errors.New("foundation/fiber: positive ReadTimeout is required")
			}
			bound, err := listen.Listen(ctx, address)
			if err != nil {
				return fmt.Errorf("foundation/fiber: listen on %s: %w", address, err)
			}
			// Plain TCP only. If TLS is added, see the ordering rule on listen.Tracker.
			tracker = listen.Track(bound)
			holder.L = tracker
			return nil
		},
		Run: func(ctx context.Context) error {
			if holder.L == nil {
				return errors.New("foundation/fiber: app was not started")
			}
			return listen.Result(ctx, app.Listener(holder.L))
		},
		Stop: func(ctx context.Context) error {
			if app == nil {
				return nil
			}
			err := app.ShutdownWithContext(ctx)
			if err != nil && ctx.Err() != nil && tracker != nil {
				// Fiber has no forced close: drop connections still serving at the deadline.
				err = errors.Join(err, tracker.CloseConns())
			}
			return errors.Join(err, holder.Close())
		},
	}
}
