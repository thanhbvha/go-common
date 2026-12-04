package eventbus

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// publishWithDedupe reserves the dedupe key, publishes, then confirms the
// reservation, or aborts it when the publish failed. The reservation outcome
// decides whether to publish, return the original ID, or fail as ambiguous. A
// failed abort or confirm is ErrDedupeAmbiguous: the outcome can no longer be
// proven.
func (e *engine) publishWithDedupe(ctx context.Context, topo Topology, msg transport.Message, runAt int64, ttl time.Duration, status *string) (PublicationResult, error) {
	deduper, ok := e.transport.(transport.PublicationDeduperWithResult)
	if !ok {
		return PublicationResult{}, ErrDedupeUnavailable
	}
	reservation, err := guardValue(panicScopeDedupe, "dedupe begin publication", nil, func() (transport.PublicationReservation, error) {
		return deduper.BeginPublicationWithResult(ctx, topo, msg.DedupeKey, msg.ID, ttl)
	})
	if err != nil {
		return PublicationResult{}, fmt.Errorf("dedupe begin: %w", err)
	}
	switch reservation.State {
	case transport.DedupeReservationAcquired:
	case transport.DedupeReservationPublished:
		if reservation.MessageID == "" {
			return PublicationResult{}, fmt.Errorf("%w: published reservation has no message ID", ErrDedupeAmbiguous)
		}
		*status = "duplicate"
		return PublicationResult{ID: reservation.MessageID, Duplicate: true}, nil
	case transport.DedupeReservationPending:
		return PublicationResult{}, fmt.Errorf("%w: unconfirmed reservation", ErrDedupeAmbiguous)
	default:
		return PublicationResult{}, fmt.Errorf("%w: unknown reservation state %d", ErrDedupeAmbiguous, reservation.State)
	}

	pubErr := e.publishMessage(ctx, topo, msg, runAt)
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.cfg.DedupeCleanupTimeout)
	defer cancel()
	if pubErr != nil {
		if abortErr := guardError(panicScopeDedupe, "dedupe abort publication", nil, func() error {
			return deduper.AbortPublication(cleanupCtx, topo, msg.DedupeKey, msg.ID)
		}); abortErr != nil {
			return PublicationResult{}, errors.Join(pubErr, ErrDedupeAmbiguous, fmt.Errorf("dedupe cleanup: %w", abortErr))
		}
		return PublicationResult{}, pubErr
	}
	if err := guardError(panicScopeDedupe, "dedupe confirm publication", nil, func() error {
		return deduper.ConfirmPublication(cleanupCtx, topo, msg.DedupeKey, msg.ID)
	}); err != nil {
		return PublicationResult{}, errors.Join(ErrDedupeAmbiguous, fmt.Errorf("durable publish confirmation: %w", err))
	}
	return PublicationResult{ID: msg.ID}, nil
}
