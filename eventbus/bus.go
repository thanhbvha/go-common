package eventbus

import (
	"context"
	"fmt"

	"github.com/thanhbvha/go-common/v2/eventbus/registry"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// CapabilityProvider optionally exposes a bus transport's guarantees without
// expanding Bus, so existing wrappers and implementations remain compatible.
type CapabilityProvider interface {
	Capabilities() (transport.Capabilities, error)
}

// Capabilities reports normalized driver guarantees with panic isolation.
func (b *bus) Capabilities() (transport.Capabilities, error) {
	return guardValue(panicScopeAdmin, "transport capabilities", nil, func() (transport.Capabilities, error) {
		return transport.NormalizeCapabilities(b.transport.Capabilities()), nil
	})
}

// Registrar declares topologies and attaches handlers. Application code that
// only wires handlers can accept this narrower interface.
type Registrar interface {
	// DeclareTask declares a competing-consumer task topology. Producer-only
	// applications can enqueue after declaration without registering a handler.
	DeclareTask(name string, opts ...TaskOption) error

	// HandleTask attaches a handler to an explicitly declared task topology.
	HandleTask(name string, handler Handler) error

	// DeclareEvent declares a fan-out event topology. Events can be published
	// without any local subscribers.
	DeclareEvent(name string, opts ...EventOption) error

	// Subscribe registers a handler for an event in a fan-out setup. For
	// compatibility it implicitly declares an undeclared event; new code should
	// call DeclareEvent first.
	Subscribe(eventName, handlerName string, handler Handler, opts ...SubscriberOption) error
}

// Publisher publishes tasks and events. Code that only produces messages can
// accept this narrower interface.
type Publisher interface {
	// Enqueue adds a job to the queue.
	Enqueue(ctx context.Context, jobType string, payload any, opts ...JobOption) error
	EnqueueWithResult(ctx context.Context, jobType string, payload any, opts ...JobOption) (PublicationResult, error)

	// EnqueueBatch publishes tasks in input order. It is bounded and non-atomic:
	// on failure, earlier items may already be durable and later items are not
	// attempted. BatchError identifies the failed index.
	EnqueueBatch(ctx context.Context, jobType string, jobs []BatchJob) error
	EnqueueBatchWithResult(ctx context.Context, jobType string, jobs []BatchJob) (BatchPublicationResult, error)

	// Publish publishes an event to its independent subscriber groups.
	Publish(ctx context.Context, eventName string, payload any, opts ...JobOption) error
	PublishWithResult(ctx context.Context, eventName string, payload any, opts ...JobOption) (PublicationResult, error)
}

// Lifecycle controls startup, shutdown, health and local intake.
type Lifecycle interface {
	// Start provisions all declared topologies before starting consumers. A
	// provisioning failure can be retried. The context bounds startup only.
	// Concurrent starts return ErrAlreadyStarted; shutdown makes Start return
	// ErrBusClosed.
	Start(ctx context.Context) error

	// Stop gracefully shuts down the bus.
	Stop(ctx context.Context) error

	// Drain stops intake and lets accepted deliveries finish handling and
	// settlement until ctx expires, then cancels workers. It closes the transport
	// after completion or forced cancellation. The first shutdown caller sets
	// the grace deadline; later callers only bound their own wait.
	Drain(ctx context.Context) error

	// Close shuts down consumers and closes the transport, including a bus
	// that has never started. Concurrent shutdown calls share one cleanup;
	// each caller can bound its own wait with ctx.
	Close(ctx context.Context) error

	// Ping checks the health of the underlying transport.
	Ping(ctx context.Context) error

	// Pause stops new local intake for every consumer of a declared topology.
	// Accepted deliveries continue handling and settlement.
	Pause(ctx context.Context, name string) error

	// Resume restarts local intake for a paused topology.
	Resume(ctx context.Context, name string) error

	// DrainTopology pauses local intake and waits for all accepted deliveries
	// for that topology to finish. It does not close the bus or transport.
	DrainTopology(ctx context.Context, name string) error
}

// Admin exposes stats and dead-letter operations.
type Admin interface {
	TopologyStats(ctx context.Context, topology TopologyRef) (transport.TopologyStats, error)
	SubscriberStats(ctx context.Context, event, subscriber string) (transport.TopologyStats, error)
	ListDeadLetters(ctx context.Context, topology TopologyRef, cursor string, limit int) (transport.DLQPage, error)
	CountDeadLetters(ctx context.Context, topology TopologyRef) (int64, error)
	RequeueDeadLetters(ctx context.Context, topology TopologyRef, ids []string) error
	// PurgeDeadLetters deletes every dead letter without confirmation.
	//
	// Deprecated: use PurgeDeadLettersConfirmedOf.
	PurgeDeadLetters(ctx context.Context, topology TopologyRef) error
}

// Bus represents the public interface for the event bus. It is the union of
// Registrar, Publisher, Lifecycle and Admin; its method set is unchanged.
type Bus interface {
	Registrar
	Publisher
	Lifecycle
	Admin
}

type bus struct {
	cfg       Config
	transport transport.Transport
	codec     *Codec
	engine    *engine
}

// Option allows customizing the bus during creation.
type Option func(*bus)

// WithTransport explicitly sets the transport driver, bypassing the registry.
func WithTransport(t transport.Transport) Option {
	return func(b *bus) {
		b.transport = t
	}
}

// Open creates and initializes a new Bus using the provided configuration.
// It resolves the driver using the registry unless overridden by WithTransport.
func Open(cfg Config, opts ...Option) (Bus, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	b := &bus{
		cfg:   cfg,
		codec: NewCodec(nil),
	}

	for _, opt := range opts {
		if opt == nil {
			return nil, fmt.Errorf("%w: nil bus option", ErrInvalidOption)
		}
		opt(b)
	}

	if b.transport == nil {
		if cfg.Driver == "" {
			return nil, fmt.Errorf("eventbus: config Driver is empty and WithTransport was not provided")
		}
		t, err := registry.Get(cfg.Driver)
		if err != nil {
			return nil, err
		}
		b.transport = t
	}

	b.engine = newEngine(b.cfg, b.transport, b.codec)

	return b, nil
}

func (b *bus) DeclareTask(name string, opts ...TaskOption) error {
	return b.engine.DeclareTask(name, opts...)
}

func (b *bus) HandleTask(name string, handler Handler) error {
	return b.engine.HandleTask(name, handler)
}

func (b *bus) DeclareEvent(name string, opts ...EventOption) error {
	return b.engine.DeclareEvent(name, opts...)
}

func (b *bus) Start(ctx context.Context) error {
	return b.engine.Start(ctx)
}

func (b *bus) Stop(ctx context.Context) error {
	return b.engine.Stop(ctx)
}

func (b *bus) Close(ctx context.Context) error {
	return b.engine.Stop(ctx)
}

func (b *bus) Drain(ctx context.Context) error {
	return b.engine.Drain(ctx)
}

func (b *bus) Enqueue(ctx context.Context, jobType string, payload any, opts ...JobOption) error {
	return b.engine.Enqueue(ctx, jobType, payload, opts...)
}

func (b *bus) EnqueueWithResult(ctx context.Context, jobType string, payload any, opts ...JobOption) (PublicationResult, error) {
	return b.engine.EnqueueWithResult(ctx, jobType, payload, opts...)
}

func (b *bus) EnqueueBatch(ctx context.Context, jobType string, jobs []BatchJob) error {
	return b.engine.EnqueueBatch(ctx, jobType, jobs)
}

func (b *bus) EnqueueBatchWithResult(ctx context.Context, jobType string, jobs []BatchJob) (BatchPublicationResult, error) {
	return b.engine.EnqueueBatchWithResult(ctx, jobType, jobs)
}

func (b *bus) Publish(ctx context.Context, eventName string, payload any, opts ...JobOption) error {
	return b.engine.PublishEvent(ctx, eventName, payload, opts...)
}

func (b *bus) PublishWithResult(ctx context.Context, eventName string, payload any, opts ...JobOption) (PublicationResult, error) {
	return b.engine.PublishEventWithResult(ctx, eventName, payload, opts...)
}

func (b *bus) Subscribe(eventName, handlerName string, handler Handler, opts ...SubscriberOption) error {
	return b.engine.Subscribe(eventName, handlerName, handler, opts...)
}

func (b *bus) Ping(ctx context.Context) error {
	release, err := b.engine.beginOperation()
	if err != nil {
		return err
	}
	defer release()
	if err := guardError(panicScopeAdmin, "transport ping", nil, func() error { return b.transport.Ping(ctx) }); err != nil {
		return err
	}
	if b.engine.isDegraded() {
		return fmt.Errorf("%w: recovered panics=%d", ErrBusDegraded, b.engine.recoveredPanicCount())
	}
	return nil
}

func (b *bus) Pause(ctx context.Context, name string) error {
	return b.adminAction(ctx, AdminOpPause, b.refByName(name), 0, func() error { return b.engine.Pause(ctx, name) })
}

func (b *bus) Resume(ctx context.Context, name string) error {
	return b.adminAction(ctx, AdminOpResume, b.refByName(name), 0, func() error { return b.engine.Resume(ctx, name) })
}

func (b *bus) DrainTopology(ctx context.Context, name string) error {
	return b.adminAction(ctx, AdminOpDrainTopology, b.refByName(name), 0, func() error { return b.engine.DrainTopology(ctx, name) })
}

// Status implements HealthReporter. It returns a snapshot of every registered
// consumer goroutine. The bus must be started; before Start the slice is empty.
func (b *bus) Status(_ context.Context) ([]ConsumerStatus, error) {
	entries := b.engine.csStore.all()
	out := make([]ConsumerStatus, len(entries))
	abandoned := int(b.engine.abandonedActive.Load())
	for i, e := range entries {
		out[i] = e.snapshot(abandoned)
	}
	return out, nil
}

// Ready implements HealthReporter. It returns nil when every consumer goroutine
// is in running or paused state; otherwise ErrBusDegraded.
func (b *bus) Ready(_ context.Context) error {
	for _, e := range b.engine.csStore.all() {
		e.mu.Lock()
		s := e.state
		e.mu.Unlock()
		switch s {
		case ConsumerStoppedPanicStorm, ConsumerStopped:
			return fmt.Errorf("%w: consumer %s/%s is %s", ErrBusDegraded, e.name, e.group, s)
		case ConsumerReconnecting:
			return fmt.Errorf("%w: consumer %s/%s is reconnecting", ErrBusDegraded, e.name, e.group)
		}
	}
	return nil
}

// RestartConsumer manually restarts a consumer that is in stopped_panic_storm state.
// It is not part of the Bus interface; use type assertion or RestartConsumerOf.
func (b *bus) RestartConsumer(ctx context.Context, ref TopologyRef, group string) error {
	return b.adminAction(ctx, AdminOpRestartConsumer, ref, 0, func() error { return b.restartConsumer(ref, group) })
}

func (b *bus) restartConsumer(ref TopologyRef, group string) error {
	key := consumerKey{kind: ref.Kind, name: ref.Name, group: group}
	cs := b.engine.csStore.get(key)
	if cs == nil {
		return fmt.Errorf("eventbus: RestartConsumer: no consumer for %s/%s/%s", ref.Kind, ref.Name, group)
	}
	cs.mu.Lock()
	s := cs.state
	cs.mu.Unlock()
	if s != ConsumerStoppedPanicStorm {
		return fmt.Errorf("eventbus: RestartConsumer: consumer %s/%s is %s, not stopped_panic_storm", ref.Name, group, s)
	}
	select {
	case cs.restartCh <- struct{}{}:
	default:
		// already signaled
	}
	return nil
}

// ResetDegraded clears the degraded flag set by infrastructure panics or
// abandoned-handler threshold. It is not part of the Bus interface.
func (b *bus) ResetDegraded(ctx context.Context) error {
	return b.adminAction(ctx, AdminOpResetDegraded, TopologyRef{}, 0, func() error {
		b.engine.degraded.Store(false)
		return nil
	})
}

// RestartConsumerOf calls RestartConsumer on b if it supports the method;
// otherwise returns ErrNotSupported.
func RestartConsumerOf(b Bus, ctx context.Context, ref TopologyRef, group string) error {
	type restarter interface {
		RestartConsumer(ctx context.Context, ref TopologyRef, group string) error
	}
	r, ok := b.(restarter)
	if !ok {
		return ErrNotSupported
	}
	return r.RestartConsumer(ctx, ref, group)
}

// StartReady calls Start and then blocks until every registered consumer has
// reached ConsumerRunning at least once, or ctx is cancelled.
// If any consumer stops before reaching running, it returns ErrBusDegraded.
// It is not part of the Bus interface; use StartReadyOf for type-safe access.
func (b *bus) StartReady(ctx context.Context) error {
	if err := b.engine.Start(ctx); err != nil {
		return err
	}
	for _, e := range b.engine.csStore.all() {
		select {
		case <-e.readyCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// Confirm all consumers are healthy; a consumer that stopped before
	// reaching running will have closed readyCh but will show as stopped.
	return b.Ready(ctx)
}

// StartReadyOf calls StartReady on b if it implements the method;
// otherwise returns ErrNotSupported.
func StartReadyOf(b Bus, ctx context.Context) error {
	type readyStarter interface {
		StartReady(ctx context.Context) error
	}
	rs, ok := b.(readyStarter)
	if !ok {
		return ErrNotSupported
	}
	return rs.StartReady(ctx)
}
