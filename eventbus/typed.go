package eventbus

import "context"

// Task binds a task name, its declaration options and its payload type, so a
// wrong name or payload type is a compile error instead of a runtime one.
// Declare it once as a package-level value and share it between producer and
// consumer code. It adds no behavior: every method calls the matching Bus
// method, and the wire format is unchanged.
type Task[T any] struct {
	name string
	opts []TaskOption
}

// NewTask returns a typed task. opts are applied by Declare.
func NewTask[T any](name string, opts ...TaskOption) Task[T] {
	return Task[T]{name: name, opts: opts}
}

// Name returns the topology name.
func (t Task[T]) Name() string { return t.name }

// Ref returns the topology reference for admin calls.
func (t Task[T]) Ref() TopologyRef { return TaskRef(t.name) }

// Declare declares the task with the options given to NewTask.
func (t Task[T]) Declare(r Registrar) error { return r.DeclareTask(t.name, t.opts...) }

// Handle attaches h to the declared task. Middlewares wrap h in the order
// given, as in Handle.
func (t Task[T]) Handle(r Registrar, h TypedHandler[T], mws ...Middleware) error {
	return r.HandleTask(t.name, Handle(h, mws...))
}

// Enqueue publishes payload to the task.
func (t Task[T]) Enqueue(ctx context.Context, p Publisher, payload T, opts ...JobOption) error {
	return p.Enqueue(ctx, t.name, payload, opts...)
}

// EnqueueWithResult is Enqueue that also returns the publication result.
func (t Task[T]) EnqueueWithResult(ctx context.Context, p Publisher, payload T, opts ...JobOption) (PublicationResult, error) {
	return p.EnqueueWithResult(ctx, t.name, payload, opts...)
}

// Event is Task for fan-out events: it binds an event name, its declaration
// options and its payload type.
type Event[T any] struct {
	name string
	opts []EventOption
}

// NewEvent returns a typed event. opts are applied by Declare.
func NewEvent[T any](name string, opts ...EventOption) Event[T] {
	return Event[T]{name: name, opts: opts}
}

// Name returns the topology name.
func (e Event[T]) Name() string { return e.name }

// Ref returns the topology reference for admin calls.
func (e Event[T]) Ref() TopologyRef { return EventRef(e.name) }

// Declare declares the event with the options given to NewEvent.
func (e Event[T]) Declare(r Registrar) error { return r.DeclareEvent(e.name, e.opts...) }

// Subscribe registers h for the subscriber group. For middleware, call
// Registrar.Subscribe with Handle(h, mws...) directly.
func (e Event[T]) Subscribe(r Registrar, group string, h TypedHandler[T], opts ...SubscriberOption) error {
	return r.Subscribe(e.name, group, Handle(h), opts...)
}

// Publish publishes payload to every subscriber group of the event.
func (e Event[T]) Publish(ctx context.Context, p Publisher, payload T, opts ...JobOption) error {
	return p.Publish(ctx, e.name, payload, opts...)
}

// PublishWithResult is Publish that also returns the publication result.
func (e Event[T]) PublishWithResult(ctx context.Context, p Publisher, payload T, opts ...JobOption) (PublicationResult, error) {
	return p.PublishWithResult(ctx, e.name, payload, opts...)
}

// Publish is the event counterpart of Enqueue: a generic helper that publishes
// a payload without needing to cast it.
func Publish[T any](ctx context.Context, p Publisher, eventName string, payload T, opts ...JobOption) error {
	return p.Publish(ctx, eventName, payload, opts...)
}
