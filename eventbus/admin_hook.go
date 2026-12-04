package eventbus

import (
	"context"
	"errors"
	"fmt"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// AdminOp names a destructive or privileged operator action passed to
// Config.AdminHook and written to the audit log.
type AdminOp string

const (
	AdminOpRequeue       AdminOp = "dlq_requeue"
	AdminOpPurge         AdminOp = "dlq_purge"
	AdminOpResetDegraded AdminOp = "reset_degraded"
	// Intake controls. count is 0: they affect consumers, not records.
	AdminOpPause           AdminOp = "pause"
	AdminOpResume          AdminOp = "resume"
	AdminOpDrainTopology   AdminOp = "drain_topology"
	AdminOpRestartConsumer AdminOp = "restart_consumer"
)

var (
	// ErrAdminDenied wraps the error returned (or the panic recovered) from
	// Config.AdminHook. The operation did not run.
	ErrAdminDenied = errors.New("eventbus: admin operation denied")

	// ErrPurgeCountMismatch means the dead-letter count differs from
	// PurgeOptions.ConfirmCount. Nothing was purged.
	ErrPurgeCountMismatch = errors.New("eventbus: dead letter count does not match confirmation")
)

// PurgeOptions confirms a purge against the count the operator saw.
type PurgeOptions struct {
	// ConfirmCount must equal the current number of dead letters.
	ConfirmCount int64
}

// adminAction authorizes op through Config.AdminHook, runs fn only if the hook
// allows it, and writes one structured audit line. Payloads, IDs and error
// text are never logged. count is the number of records affected, or -1 when
// unknown.
func (b *bus) adminAction(ctx context.Context, op AdminOp, ref TopologyRef, count int64, fn func() error) error {
	cfg := b.engine.cfg
	result := "ok"
	var err error
	if hook := cfg.AdminHook; hook != nil {
		// A panicking hook denies: an authorization check that crashes must not allow.
		if herr := guardError(panicScopeAdmin, "admin hook", nil, func() error { return hook(ctx, op, ref, int(count)) }); herr != nil {
			result = "denied"
			err = fmt.Errorf("%w: %s: %w", ErrAdminDenied, op, herr)
		}
	}
	if err == nil {
		if err = fn(); err != nil {
			result = "error"
		}
	}
	cfg.Logger.Info("eventbus: admin operation", "op", string(op), "kind", ref.Kind.String(), "name", ref.Name, "count", count, "result", result)
	return err
}

// refByName resolves a task or event name to a TopologyRef for the hook. An
// undeclared name keeps Kind == TaskTopology; the operation then fails with its
// own error after authorization, so the hook runs first and a denied caller
// cannot probe which names exist.
func (b *bus) refByName(name string) TopologyRef {
	b.engine.mu.RLock()
	defer b.engine.mu.RUnlock()
	if _, ok := b.engine.eventTopologies[name]; ok {
		if _, isTask := b.engine.taskTopologies[name]; !isTask {
			return EventRef(name)
		}
	}
	return TaskRef(name)
}

// dlqCount returns the dead-letter count, or -1 when the transport cannot say.
func (b *bus) dlqCount(ctx context.Context, admin transport.DLQAdmin, topo Topology) int64 {
	n, err := guardValue(panicScopeAdmin, "DLQ count", nil, func() (int64, error) { return admin.Count(ctx, topo) })
	if err != nil {
		return -1
	}
	return n
}

// PurgeDeadLettersConfirmed purges only if the current dead-letter count equals
// opts.ConfirmCount, so a stale or mistaken target fails instead of deleting.
// The check and the purge are not atomic: records that arrive in between are
// purged too. It is not part of the Bus interface; use
// PurgeDeadLettersConfirmedOf.
func (b *bus) PurgeDeadLettersConfirmed(ctx context.Context, ref TopologyRef, opts PurgeOptions) error {
	release, err := b.engine.beginOperation()
	if err != nil {
		return err
	}
	defer release()
	topo, err := b.adminTopology(ref)
	if err != nil {
		return err
	}
	admin, ok := b.transport.(transport.DLQAdmin)
	if !ok {
		return fmt.Errorf("eventbus: DLQ purge: %w", ErrNotSupported)
	}
	count, err := guardValue(panicScopeAdmin, "DLQ count", nil, func() (int64, error) { return admin.Count(ctx, topo) })
	if err != nil {
		return err
	}
	if count != opts.ConfirmCount {
		return fmt.Errorf("%w: have %d, confirmed %d", ErrPurgeCountMismatch, count, opts.ConfirmCount)
	}
	return b.adminAction(ctx, AdminOpPurge, ref, count, func() error {
		return guardError(panicScopeAdmin, "DLQ purge", nil, func() error { return admin.Purge(ctx, topo) })
	})
}

// PurgeDeadLettersConfirmedOf calls PurgeDeadLettersConfirmed on b if it
// implements the method; otherwise it returns ErrNotSupported.
func PurgeDeadLettersConfirmedOf(b Bus, ctx context.Context, ref TopologyRef, opts PurgeOptions) error {
	type confirmedPurger interface {
		PurgeDeadLettersConfirmed(ctx context.Context, ref TopologyRef, opts PurgeOptions) error
	}
	p, ok := b.(confirmedPurger)
	if !ok {
		return ErrNotSupported
	}
	return p.PurgeDeadLettersConfirmed(ctx, ref, opts)
}
