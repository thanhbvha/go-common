package eventbus

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func (e *engine) Enqueue(ctx context.Context, jobType string, payload any, opts ...JobOption) error {
	release, err := e.beginOperation()
	if err != nil {
		return err
	}
	defer release()
	_, err = e.publish(ctx, TaskTopology, jobType, payload, opts...)
	return err
}

func (e *engine) EnqueueWithResult(ctx context.Context, jobType string, payload any, opts ...JobOption) (PublicationResult, error) {
	release, err := e.beginOperation()
	if err != nil {
		return PublicationResult{}, err
	}
	defer release()
	return e.publish(ctx, TaskTopology, jobType, payload, opts...)
}

func (e *engine) EnqueueBatch(ctx context.Context, jobType string, jobs []BatchJob) error {
	release, err := e.beginOperation()
	if err != nil {
		return err
	}
	defer release()
	if len(jobs) == 0 {
		return fmt.Errorf("%w: batch must contain at least one job", ErrInvalidOption)
	}
	if len(jobs) > MaxBatchJobs {
		return fmt.Errorf("%w: batch has %d jobs, maximum is %d", ErrInvalidOption, len(jobs), MaxBatchJobs)
	}
	for index, job := range jobs {
		if err := ctx.Err(); err != nil {
			return &BatchError{Index: index, Err: err}
		}
		if _, err := e.publish(ctx, TaskTopology, jobType, job.Payload, job.Options...); err != nil {
			return &BatchError{Index: index, Err: err}
		}
	}
	return nil
}

func (e *engine) EnqueueBatchWithResult(ctx context.Context, jobType string, jobs []BatchJob) (BatchPublicationResult, error) {
	release, err := e.beginOperation()
	if err != nil {
		return BatchPublicationResult{}, err
	}
	defer release()
	if len(jobs) == 0 {
		return BatchPublicationResult{}, fmt.Errorf("%w: batch must contain at least one job", ErrInvalidOption)
	}
	if len(jobs) > MaxBatchJobs {
		return BatchPublicationResult{}, fmt.Errorf("%w: batch has %d jobs, maximum is %d", ErrInvalidOption, len(jobs), MaxBatchJobs)
	}
	result := BatchPublicationResult{Results: make([]PublicationResult, 0, len(jobs))}
	for index, job := range jobs {
		if err := ctx.Err(); err != nil {
			return result, &BatchError{Index: index, Err: err}
		}
		published, err := e.publish(ctx, TaskTopology, jobType, job.Payload, job.Options...)
		if err != nil {
			return result, &BatchError{Index: index, Err: err}
		}
		result.Results = append(result.Results, published)
	}
	return result, nil
}

func (e *engine) PublishEvent(ctx context.Context, eventName string, payload any, opts ...JobOption) error {
	release, err := e.beginOperation()
	if err != nil {
		return err
	}
	defer release()
	_, err = e.publish(ctx, EventTopology, eventName, payload, opts...)
	return err
}

func (e *engine) PublishEventWithResult(ctx context.Context, eventName string, payload any, opts ...JobOption) (PublicationResult, error) {
	release, err := e.beginOperation()
	if err != nil {
		return PublicationResult{}, err
	}
	defer release()
	return e.publish(ctx, EventTopology, eventName, payload, opts...)
}

func (e *engine) publish(ctx context.Context, kind TopologyKind, name string, payload any, opts ...JobOption) (publication PublicationResult, result error) {
	if err := validateName("topology name", name); err != nil {
		return PublicationResult{}, err
	}
	ctx, endSpan := safeTraceStart(e.cfg.Tracer, ctx, "eventbus.publish", nil)
	defer endSpan()
	status := "success"
	defer func() {
		if result != nil {
			status = "error"
		}
		safeMetric(func() { e.cfg.Metrics.IncEnqueue(name, status) })
		e.traceOutcome(ctx, "publish", status)
	}()
	topo, hasTopo := e.publishTopology(kind, name)
	if !hasTopo {
		return PublicationResult{}, ErrUnknownJobType
	}
	env, msg, err := e.buildPublication(ctx, topo, kind, name, payload, opts...)
	if err != nil {
		return PublicationResult{}, err
	}
	if msg.OrderingKey != "" {
		if err := e.requireBrokerOrdering(); err != nil {
			return PublicationResult{}, err
		}
	}

	// Only transport I/O is bounded; the trace context above stays unbounded.
	ioCtx := ctx
	if e.cfg.PublishTimeout > 0 {
		var cancel context.CancelFunc
		ioCtx, cancel = context.WithTimeout(ctx, e.cfg.PublishTimeout)
		defer cancel()
	}

	// Handle deduplication.
	if msg.DedupeKey != "" {
		dedupeTTL := time.Duration(env.DedupeTTL)
		if dedupeTTL == 0 {
			dedupeTTL = e.cfg.DedupeTTL
		}
		return e.publishWithDedupe(ioCtx, topo, msg, env.RunAt, dedupeTTL, &status)
	}

	pubErr := e.publishMessage(ioCtx, topo, msg, env.RunAt)

	if pubErr != nil {
		return PublicationResult{}, pubErr
	}

	return PublicationResult{ID: msg.ID}, nil
}

func (e *engine) publishTopology(kind TopologyKind, name string) (Topology, bool) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if kind == TaskTopology {
		topo, ok := e.taskTopologies[name]
		return topo, ok
	}
	topo, ok := e.eventTopologies[name]
	return topo, ok
}

// buildPublication builds, validates and encodes the envelope and the
// transport message for one publish call.
func (e *engine) buildPublication(ctx context.Context, topo Topology, kind TopologyKind, name string, payload any, opts ...JobOption) (*Envelope, transport.Message, error) {
	limits := e.topologyLimits(topo)
	maxAttempts := e.cfg.MaxAttempts
	if limits.maxAttempts > 0 {
		maxAttempts = limits.maxAttempts
	}
	env, err := e.codec.buildEnvelope(kind, name, payload, maxAttempts, opts...)
	if err != nil {
		return nil, transport.Message{}, err
	}
	if env.RunAt > time.Now().UnixMilli() && !delayEnabled(topo) {
		return nil, transport.Message{}, ErrNotSupported
	}
	env.Headers = cloneHeaders(env.Headers)
	if injector, ok := e.cfg.Tracer.(TraceInjector); ok {
		if env.Headers == nil {
			env.Headers = make(Headers)
		}
		safeTraceInject(injector, ctx, env.Headers)
	}
	// Reject metadata the consumer would quarantine before acknowledging a
	// publication. Transactional outboxes must not mark an undeliverable envelope
	// published; tracing injection participates in the same bounds.
	if reason, err := validateEnvelopeRoute(env, kind, name); err != nil {
		return nil, transport.Message{}, fmt.Errorf("%w: %s", ErrInvalidOption, reason)
	}
	data, err := json.Marshal(env)
	if err != nil {
		return nil, transport.Message{}, err
	}
	if len(data) > limits.maxPayloadBytes {
		return nil, transport.Message{}, payloadTooLargeError(len(data), limits.maxPayloadBytes)
	}

	return env, transport.Message{
		ID:             env.ID,
		Type:           env.Type,
		Payload:        data,
		OrderingKey:    env.OrderingKey,
		ConcurrencyKey: env.ConcurrencyKey,
		DedupeKey:      env.DedupeKey,
		Headers:        cloneHeaders(env.Headers),
	}, nil
}

func (e *engine) requireBrokerOrdering() error {
	capabilities, err := guardValue(panicScopePublish, "transport capabilities", nil, func() (transport.Capabilities, error) {
		return e.transport.Capabilities(), nil
	})
	if err != nil {
		return err
	}
	if !capabilities.SupportsBrokerOrdering() {
		return ErrNotSupported
	}
	return nil
}

func (e *engine) publishMessage(ctx context.Context, topo Topology, msg transport.Message, runAt int64) error {
	if runAt > 0 {
		return guardError(panicScopePublish, "transport publish at", nil, func() error {
			return e.transport.PublishAt(ctx, topo, msg, time.UnixMilli(runAt))
		})
	}
	return guardError(panicScopePublish, "transport publish", nil, func() error {
		return e.transport.Publish(ctx, topo, msg)
	})
}
