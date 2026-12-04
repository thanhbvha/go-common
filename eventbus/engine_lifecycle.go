package eventbus

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func (e *engine) Start(ctx context.Context) (err error) {
	if err := e.beginStart(ctx); err != nil {
		return err
	}

	// Stop can interrupt provisioning without waiting for the registry lock.
	startCtx, cancel := context.WithCancel(ctx)
	stopCancel := context.AfterFunc(e.ctx, cancel)
	defer func() {
		stopCancel()
		cancel()
		e.mu.Lock()
		if atomic.LoadInt32(&e.state) == stateStarting {
			atomic.StoreInt32(&e.state, stateNew)
		}
		close(e.startDone)
		e.mu.Unlock()
	}()

	if err := e.provisionTopologies(startCtx); err != nil {
		return err
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if atomic.LoadInt32(&e.state) != stateStarting {
		return ErrBusClosed
	}
	if err := startCtx.Err(); err != nil {
		return err
	}
	atomic.StoreInt32(&e.state, stateRunning)
	e.launchConsumers()

	return nil
}

// beginStart validates the state and moves the engine to stateStarting.
func (e *engine) beginStart(ctx context.Context) error {
	e.operationMu.Lock()
	e.mu.Lock()
	switch atomic.LoadInt32(&e.state) {
	case stateStopping, stateStopped:
		e.mu.Unlock()
		e.operationMu.Unlock()
		return ErrBusClosed
	case stateStarting, stateRunning:
		e.mu.Unlock()
		e.operationMu.Unlock()
		return ErrAlreadyStarted
	}
	if err := ctx.Err(); err != nil {
		e.mu.Unlock()
		e.operationMu.Unlock()
		return err
	}
	if err := e.validateCapacityPlan(); err != nil {
		e.mu.Unlock()
		e.operationMu.Unlock()
		return err
	}
	if err := e.checkStartProfile(); err != nil {
		e.mu.Unlock()
		e.operationMu.Unlock()
		return err
	}
	atomic.StoreInt32(&e.state, stateStarting)
	e.startDone = make(chan struct{})
	e.mu.Unlock()
	e.operationMu.Unlock()
	return nil
}

// provisionTopologies ensures every topology and subscription on the broker.
func (e *engine) provisionTopologies(startCtx context.Context) error {
	for jobType, topo := range e.taskTopologies {
		if err := guardError(panicScopeProvisioning, "ensure task topology", nil, func() error { return e.transport.EnsureTopology(startCtx, topo) }); err != nil {
			return fmt.Errorf("ensure task topology for %s failed: %w", jobType, err)
		}
	}
	for eventName, topo := range e.eventTopologies {
		if err := guardError(panicScopeProvisioning, "ensure event topology", nil, func() error { return e.transport.EnsureTopology(startCtx, topo) }); err != nil {
			return fmt.Errorf("ensure event topology for %s failed: %w", eventName, err)
		}
	}
	if provisioner, ok := e.transport.(transport.SubscriptionProvisioner); ok {
		for jobType, topo := range e.taskTopologies {
			if err := guardError(panicScopeProvisioning, "ensure task subscription", nil, func() error { return provisioner.EnsureSubscription(startCtx, transport.Subscription{Topology: topo}) }); err != nil {
				return fmt.Errorf("ensure task subscription for %s failed: %w", jobType, err)
			}
		}
		for eventName, subscribers := range e.subTopologies {
			for group, topo := range subscribers {
				if err := guardError(panicScopeProvisioning, "ensure event subscription", nil, func() error {
					return provisioner.EnsureSubscription(startCtx, transport.Subscription{Topology: topo, Group: group})
				}); err != nil {
					return fmt.Errorf("ensure event subscription for %s/%s failed: %w", eventName, group, err)
				}
			}
		}
		// Groups declared by WithSubscriberGroups but without a local handler.
		for eventName, topo := range e.eventTopologies {
			for _, group := range subscriberGroups(topo) {
				if _, local := e.subTopologies[eventName][group]; local {
					continue
				}
				if err := guardError(panicScopeProvisioning, "ensure declared subscription", nil, func() error {
					return provisioner.EnsureSubscription(startCtx, transport.Subscription{Topology: topo, Group: group})
				}); err != nil {
					return fmt.Errorf("ensure declared subscription for %s/%s failed: %w", eventName, group, err)
				}
			}
		}
	}
	return nil
}

// launchConsumers starts one consumer loop per handler; e.mu must be held.
func (e *engine) launchConsumers() {
	// Start consumers for Work-Queue
	for jobType, handler := range e.handlers {
		key := consumerKey{kind: TaskTopology, name: jobType}
		e.controls[key] = newConsumerControl()
		e.policies[key] = newProcessingPolicy(e.taskTopologies[jobType])
		e.csStore.register(key, TaskTopology, jobType, "")
		e.wg.Add(1)
		go e.runConsumerLoop(TaskTopology, jobType, "", handler)
	}

	// Start consumers for Pub-Sub
	for eventName, handlers := range e.subscribers {
		for handlerName, handler := range handlers {
			key := consumerKey{kind: EventTopology, name: eventName, group: handlerName}
			e.controls[key] = newConsumerControl()
			e.policies[key] = newProcessingPolicy(e.subTopologies[eventName][handlerName])
			e.csStore.register(key, EventTopology, eventName, handlerName)
			e.wg.Add(1)
			go e.runConsumerLoop(EventTopology, eventName, handlerName, handler)
		}
	}
}

func (e *engine) Stop(ctx context.Context) error {
	return e.Drain(ctx)
}

func (e *engine) Drain(ctx context.Context) error {
	e.operationMu.Lock()
	e.mu.Lock()
	if e.stopDone == nil {
		e.stopDone = make(chan struct{})
		atomic.StoreInt32(&e.state, stateStopping)
		e.cancel()
		go e.shutdown(ctx, e.startDone)
	}
	done := e.stopDone
	e.mu.Unlock()
	e.operationMu.Unlock()
	// Once shutdown is complete, its recorded result wins even if this caller
	// supplies an already-canceled waiting context.
	select {
	case <-done:
		return e.stopErr
	default:
	}
	select {
	case <-done:
		return e.stopErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// The first shutdown caller owns cleanup; all later callers join it with their
// own waiting deadline. Provisioning and WaitGroup.Add must finish before Wait.
func (e *engine) shutdown(ctx context.Context, startDone <-chan struct{}) {
	var shutdownErr error
	completed := false
	defer func() {
		if !completed {
			_ = recover()
			shutdownErr = errors.Join(shutdownErr, newRecoveredPanicError(panicScopeShutdown, "shutdown"))
		}
		e.finishShutdown(shutdownErr)
	}()
	shutdownErr = e.performShutdown(ctx, startDone)
	completed = true
}

func (e *engine) performShutdown(ctx context.Context, startDone <-chan struct{}) error {
	done := make(chan struct{})
	go func() {
		defer close(done)
		completed := false
		defer func() {
			if completed {
				return
			}
			_ = recover()
			e.recordInfrastructurePanic()
		}()
		if startDone != nil {
			<-startDone
		}
		e.wg.Wait()
		completed = true
	}()

	// Apply ShutdownTimeout when it is set and the caller has no tighter deadline.
	drainCtx := ctx
	if t := e.cfg.ShutdownTimeout; t > 0 {
		if dl, ok := ctx.Deadline(); !ok || time.Until(dl) > t {
			var cancel context.CancelFunc
			drainCtx, cancel = context.WithTimeout(ctx, t)
			defer cancel()
		}
	}

	select {
	case <-done:
		e.workerCancel()
		return guardError(panicScopeShutdown, "transport close", nil, func() error { return e.transport.Close(ctx) })
	case <-drainCtx.Done():
		e.workerCancel()
		closeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), e.cfg.CloseTimeout)
		defer cancel()
		closeErr := guardError(panicScopeShutdown, "transport close", nil, func() error { return e.transport.Close(closeCtx) })
		return errors.Join(drainCtx.Err(), closeErr)
	}
}

func (e *engine) finishShutdown(err error) {
	e.mu.Lock()
	e.stopErr = err
	atomic.StoreInt32(&e.state, stateStopped)
	if e.stopDone != nil {
		close(e.stopDone)
	}
	e.mu.Unlock()
}
