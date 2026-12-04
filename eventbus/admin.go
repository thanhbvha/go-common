package eventbus

import (
	"context"
	"fmt"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// TopologyRef explicitly selects a task or event topology for administration.
type TopologyRef struct {
	Kind TopologyKind
	Name string
}

func TaskRef(name string) TopologyRef  { return TopologyRef{Kind: TaskTopology, Name: name} }
func EventRef(name string) TopologyRef { return TopologyRef{Kind: EventTopology, Name: name} }

func (b *bus) adminTopology(ref TopologyRef) (Topology, error) {
	if err := validateName("topology name", ref.Name); err != nil {
		return Topology{}, err
	}
	if ref.Kind != TaskTopology && ref.Kind != EventTopology {
		return Topology{}, fmt.Errorf("%w: unknown topology kind %d", ErrInvalidOption, ref.Kind)
	}
	b.engine.mu.RLock()
	defer b.engine.mu.RUnlock()
	var topo Topology
	var ok bool
	if ref.Kind == TaskTopology {
		topo, ok = b.engine.taskTopologies[ref.Name]
	} else {
		topo, ok = b.engine.eventTopologies[ref.Name]
	}
	if !ok {
		return Topology{}, fmt.Errorf("%w: %s %q", ErrUndeclaredTopology, ref.Kind.String(), ref.Name)
	}
	return topo, nil
}

func (b *bus) adminEventTopology(ref TopologyRef, subscriber string) (Topology, error) {
	if ref.Kind != EventTopology || subscriber == "" {
		return b.adminTopology(ref)
	}
	if err := validateName("subscriber name", subscriber); err != nil {
		return Topology{}, err
	}
	b.engine.mu.RLock()
	defer b.engine.mu.RUnlock()
	topo, ok := b.engine.subTopologies[ref.Name][subscriber]
	if !ok {
		return Topology{}, fmt.Errorf("%w: event %q subscriber %q", ErrUndeclaredTopology, ref.Name, subscriber)
	}
	return topo, nil
}

func (b *bus) TopologyStats(ctx context.Context, ref TopologyRef) (transport.TopologyStats, error) {
	release, err := b.engine.beginOperation()
	if err != nil {
		return transport.TopologyStats{}, err
	}
	defer release()
	topo, err := b.adminTopology(ref)
	if err != nil {
		return transport.TopologyStats{}, err
	}
	reader, ok := b.transport.(transport.StatsReader)
	if !ok {
		return transport.TopologyStats{}, fmt.Errorf("eventbus: stats: %w", ErrNotSupported)
	}
	stats, err := guardValue(panicScopeAdmin, "topology stats", nil, func() (transport.TopologyStats, error) { return reader.Stats(ctx, topo) })
	if err == nil {
		b.engine.observeStats(MetricLabels{Kind: topo.Kind.String(), Name: ref.Name}, stats)
	}
	return stats, err
}

func (b *bus) SubscriberStats(ctx context.Context, event, subscriber string) (transport.TopologyStats, error) {
	release, err := b.engine.beginOperation()
	if err != nil {
		return transport.TopologyStats{}, err
	}
	defer release()
	topo, err := b.adminEventTopology(EventRef(event), subscriber)
	if err != nil {
		return transport.TopologyStats{}, err
	}
	reader, ok := b.transport.(transport.SubscriptionStatsReader)
	if !ok {
		return transport.TopologyStats{}, fmt.Errorf("eventbus: subscriber stats: %w", ErrNotSupported)
	}
	stats, err := guardValue(panicScopeAdmin, "subscriber stats", nil, func() (transport.TopologyStats, error) {
		return reader.SubscriptionStats(ctx, transport.Subscription{Topology: topo, Group: subscriber})
	})
	if err == nil {
		b.engine.observeStats(MetricLabels{Kind: topo.Kind.String(), Name: event, Group: subscriber}, stats)
	}
	return stats, err
}

func (b *bus) ListDeadLetters(ctx context.Context, ref TopologyRef, cursor string, limit int) (transport.DLQPage, error) {
	release, err := b.engine.beginOperation()
	if err != nil {
		return transport.DLQPage{}, err
	}
	defer release()
	topo, err := b.adminTopology(ref)
	if err != nil {
		return transport.DLQPage{}, err
	}
	if cursorAdmin, ok := b.transport.(transport.CursorDLQAdmin); ok {
		return guardValue(panicScopeAdmin, "DLQ list page", nil, func() (transport.DLQPage, error) { return cursorAdmin.ListPage(ctx, topo, cursor, limit) })
	}
	if cursor != "" {
		return transport.DLQPage{}, fmt.Errorf("eventbus: DLQ cursor pagination: %w", ErrNotSupported)
	}
	admin, ok := b.transport.(transport.DLQAdmin)
	if !ok {
		return transport.DLQPage{}, fmt.Errorf("eventbus: DLQ list: %w", ErrNotSupported)
	}
	records, err := guardValue(panicScopeAdmin, "DLQ list", nil, func() ([]transport.DeadLetter, error) { return admin.List(ctx, topo, 0, limit) })
	return transport.DLQPage{Records: records}, err
}

func (b *bus) CountDeadLetters(ctx context.Context, ref TopologyRef) (int64, error) {
	release, err := b.engine.beginOperation()
	if err != nil {
		return 0, err
	}
	defer release()
	topo, err := b.adminTopology(ref)
	if err != nil {
		return 0, err
	}
	admin, ok := b.transport.(transport.DLQAdmin)
	if !ok {
		return 0, fmt.Errorf("eventbus: DLQ count: %w", ErrNotSupported)
	}
	return guardValue(panicScopeAdmin, "DLQ count", nil, func() (int64, error) { return admin.Count(ctx, topo) })
}

func (b *bus) RequeueDeadLetters(ctx context.Context, ref TopologyRef, ids []string) error {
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
		return fmt.Errorf("eventbus: DLQ requeue: %w", ErrNotSupported)
	}
	return b.adminAction(ctx, AdminOpRequeue, ref, int64(len(ids)), func() error {
		return guardError(panicScopeAdmin, "DLQ requeue", nil, func() error { return admin.Requeue(ctx, topo, ids) })
	})
}

// PurgeDeadLetters deletes every dead letter without confirmation.
//
// Deprecated: use PurgeDeadLettersConfirmedOf, which refuses to purge when the
// count differs from the one the operator saw.
func (b *bus) PurgeDeadLetters(ctx context.Context, ref TopologyRef) error {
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
	return b.adminAction(ctx, AdminOpPurge, ref, b.dlqCount(ctx, admin, topo), func() error {
		return guardError(panicScopeAdmin, "DLQ purge", nil, func() error { return admin.Purge(ctx, topo) })
	})
}
