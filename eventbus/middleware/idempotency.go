// Package middleware holds optional eventbus.Middleware that is not worth the
// engine's own complexity. The engine already enforces per-topology timeouts
// (WithProcessTimeout), logs handler errors and emits metrics and outcomes, so
// there is deliberately no Timeout, Logging or Metrics middleware here.
package middleware

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
)

// State is what an IdempotencyStore knows about a key.
type State int

const (
	// Fresh means no delivery has claimed the key: the handler may run.
	Fresh State = iota
	// InProgress means another delivery holds the key (or crashed holding it
	// and the claim has not expired yet): the handler must not run now.
	InProgress
	// Done means the effect was already applied: skip the handler.
	Done
)

// IdempotencyStore records which deliveries already applied their effect. It
// must be safe for concurrent use, and Begin must be an atomic claim: of many
// concurrent Begin calls for one Fresh key exactly one returns Fresh.
//
// The store should expire an InProgress claim after a lease longer than the
// handler's ProcessTimeout. Complete and Abort may never run if the process is
// killed or the handler is abandoned after a timeout; without expiry such a key
// is stuck InProgress and its message is retried until it dead-letters.
type IdempotencyStore interface {
	// Begin claims key. It returns Fresh to the one caller that may run the
	// effect, InProgress or Done to everyone else.
	Begin(ctx context.Context, key string) (State, error)
	// Complete marks key Done after the handler returned success.
	Complete(ctx context.Context, key string) error
	// Abort releases the claim so a retry or redrive can run the handler again.
	Abort(ctx context.Context, key string) error
}

// ErrInProgress is returned when another delivery holds the key. The engine
// treats it as a retryable failure, so the message comes back under the
// RetryPolicy and consumes one attempt.
var ErrInProgress = errors.New("eventbus/middleware: idempotency key in progress")

// ErrStoreFailed wraps an IdempotencyStore error (Begin or Complete). The
// handler is not run when Begin fails: with the store down, running it could
// repeat an effect, so the delivery is retried instead.
var ErrStoreFailed = errors.New("eventbus/middleware: idempotency store failed")

// cleanupTimeout bounds Complete and Abort. They run on a context detached from
// the handler's, because a handler that timed out has a canceled context and the
// release must still reach the store.
// The 5s budget is fixed and not configurable.
const cleanupTimeout = 5 * time.Second

// Option configures Idempotency.
type Option func(*config)

type config struct{ scope string }

// WithScope namespaces the keys. Every subscriber group of one event receives
// the same job ID, so groups that share a store must use different scopes (for
// example the group name) or the first group to run would suppress the others.
func WithScope(scope string) Option { return func(c *config) { c.scope = scope } }

// Idempotency makes a handler run its effect at most once per job. It claims
// scope+type+job ID in store before calling the next handler:
//
//   - Fresh: run the handler, then Complete on success.
//   - Done: skip (eventbus.MarkSkip, acked as a success with outcome "skip").
//   - InProgress: return ErrInProgress (retried under the RetryPolicy).
//   - store error: return ErrStoreFailed without running the handler.
//
// After the handler: nil or a SkipError calls Complete; any other error
// (including PermanentError and RetryAfter) or a panic calls Abort, so a retry
// or a dead-letter redrive runs the handler again. A panic is not recovered
// here; the engine recovers it.
//
// This is a claim-then-run guard, not a transaction: if the process dies after
// the effect but before Complete, the claim expires and the effect can run
// again. It also keys on the job ID, which a producer retry without
// WithMessageID/WithDedupeKey changes. When the effect is a database write,
// prefer db/messaging/consumer/eventbus.WrapInbox, which commits the receipt in
// the same transaction as the effect.
//
// A nil store yields a nil Middleware, which Handle (and therefore HandleTask)
// rejects with ErrNilHandler, like any other nil middleware.
func Idempotency(store IdempotencyStore, opts ...Option) eventbus.Middleware {
	if store == nil {
		return nil
	}
	var cfg config
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return func(next eventbus.Handler) eventbus.Handler {
		return func(ctx context.Context, job eventbus.Job) (err error) {
			key := idempotencyKey(cfg.scope, job.Type(), job.ID())
			state, berr := store.Begin(ctx, key)
			if berr != nil {
				return fmt.Errorf("%w: begin: %w", ErrStoreFailed, berr)
			}
			switch state {
			case Done:
				return eventbus.MarkSkip("idempotent_duplicate")
			case InProgress:
				return ErrInProgress
			case Fresh:
			default:
				return fmt.Errorf("%w: begin returned unknown state %d", ErrStoreFailed, state)
			}

			finished := false
			defer func() {
				if finished {
					return
				}
				// next panicked (or exited the goroutine): release the claim and
				// let the panic continue to the engine.
				_ = release(ctx, store.Abort, key) // best effort; the panic continues
			}()
			err = next(ctx, job)
			finished = true

			if err == nil || isSkip(err) {
				if cerr := release(ctx, store.Complete, key); cerr != nil {
					// The effect is applied but not recorded: return only the
					// store error so the message is retried. Joining a SkipError
					// here would make the engine ack it and lose the record.
					return fmt.Errorf("%w: complete: %w", ErrStoreFailed, cerr)
				}
				return err
			}
			_ = release(ctx, store.Abort, key) // best effort; the handler's error wins
			return err
		}
	}
}

func isSkip(err error) bool {
	var skip *eventbus.SkipError
	return errors.As(err, &skip)
}

func release(ctx context.Context, op func(context.Context, string) error, key string) error {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	return op(cctx, key)
}

// idempotencyKey length-prefixes each part so no (scope, type, id) triple can
// collide with another by shifting characters between parts.
func idempotencyKey(scope, jobType, id string) string {
	return strconv.Itoa(len(scope)) + ":" + scope + strconv.Itoa(len(jobType)) + ":" + jobType + strconv.Itoa(len(id)) + ":" + id
}
