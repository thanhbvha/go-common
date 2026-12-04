package eventbus

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func (e *engine) runConsumerLoop(kind TopologyKind, jobType, handlerName string, handler Handler) {
	completed := false
	defer func() {
		if completed {
			return
		}
		_ = recover()
		e.recordInfrastructurePanic()
		e.cfg.Logger.ErrorAsync("eventbus: consumer supervisor panic recovered", "job_type", jobType, "handler_name", handlerName, "stack", capturePanicStack(4))
		// Update state so Status/Ready see the consumer is gone.
		key := consumerKey{kind: kind, name: jobType, group: handlerName}
		if cs := e.csStore.get(key); cs != nil {
			cs.set(ConsumerStopped)
			cs.closeReady()
		}
	}()
	e.consumeLoop(kind, jobType, handlerName, handler)
	completed = true
}

func (e *engine) consumeLoop(kind TopologyKind, jobType string, handlerName string, handler Handler) {
	defer e.wg.Done()
	control := e.controlFor(consumerKey{kind: kind, name: jobType, group: handlerName})
	key := consumerKey{kind: kind, name: jobType, group: handlerName}
	cs := e.csStore.get(key)

	topo := e.consumerTopology(kind, jobType, handlerName)

	sub := transport.Subscription{Topology: topo, Group: handlerName}
	backoff := ExponentialBackoff{
		Initial: e.cfg.Reconnect.Initial,
		Max:     e.cfg.Reconnect.Max,
		Factor:  e.cfg.Reconnect.Factor,
		Jitter:  !e.cfg.Reconnect.DisableJitter,
	}
	if val := e.topologyLimits(topo).maxAttempts; val > 0 {
		e.cfg.Logger.InfoAsync("MaxAttempts override", "job_type", jobType, "max", val)
	}
	consecutivePanics := 0
	consecutiveEnds := 0
	for attempt := 1; e.ctx.Err() == nil; {
		if !control.waitReady(e.ctx) {
			if cs != nil {
				cs.set(ConsumerStopped)
				cs.closeReady()
			}
			return
		}
		if cs != nil {
			cs.setRunning() // also closes readyCh via readyOnce
		}
		started := time.Now()
		err := e.consumeSession(sub, handler)
		if e.ctx.Err() != nil || atomic.LoadInt32(&e.state) != stateRunning {
			if cs != nil {
				cs.set(ConsumerStopped)
				cs.closeReady()
			}
			return
		}
		if control.isPaused() {
			if cs != nil {
				cs.set(ConsumerPaused)
			}
			continue
		}
		if errors.Is(err, ErrRecoveredPanic) {
			consecutivePanics++
			if consecutivePanics >= maxConsecutiveConsumerPanics {
				e.cfg.Logger.ErrorAsync("eventbus: consumer stopped after panic storm", "job_type", jobType, "handler_name", handlerName)
				if cs != nil {
					cs.set(ConsumerStoppedPanicStorm)
					cs.closeReady()
				}
				if e.cfg.PanicStormCooldown > 0 {
					// Auto-restart after cooldown sleep.
					e.cfg.Logger.WarnAsync("eventbus: consumer will restart after panic storm cooldown",
						"job_type", jobType, "handler_name", handlerName,
						"cooldown", e.cfg.PanicStormCooldown.String())
					timer := time.NewTimer(e.cfg.PanicStormCooldown)
					select {
					case <-e.ctx.Done():
						timer.Stop()
						if cs != nil {
							cs.set(ConsumerStopped)
						}
						return
					case <-timer.C:
					}
					consecutivePanics = 0
					if cs != nil {
						cs.set(ConsumerStarting)
					}
					continue
				}
				// PanicStormCooldown == 0: block until manual RestartConsumer or shutdown.
				// Restart resets consecutivePanics; another storm stops the consumer again.
				if cs != nil {
					select {
					case <-cs.restartCh:
						consecutivePanics = 0
						cs.set(ConsumerStarting)
						continue
					case <-e.ctx.Done():
						cs.set(ConsumerStopped)
						return
					}
				}
				return
			}
		} else if time.Since(started) >= time.Minute {
			consecutivePanics = 0
		}
		// A session-local cancellation is reconnectable while the engine is
		// alive. Even a nil return needs backoff to avoid a hot reconnect loop.
		if time.Since(started) >= time.Minute {
			attempt = 1
			consecutiveEnds = 0
			if cs != nil {
				cs.resetFailures()
			}
		}
		e.logSessionEnd(err, consecutiveEnds, jobType, handlerName)
		failureCode := ""
		if err != nil && !errors.Is(err, context.Canceled) {
			consecutiveEnds++
			failureCode = safeErrorType(err)
		}
		if cs != nil {
			cs.setReconnecting(failureCode)
		}
		timer := time.NewTimer(backoff.NextBackoff(attempt))
		select {
		case <-e.ctx.Done():
			timer.Stop()
			if cs != nil {
				cs.set(ConsumerStopped)
				cs.closeReady()
			}
			return
		case <-timer.C:
		}
		if e.ctx.Err() != nil {
			if cs != nil {
				cs.set(ConsumerStopped)
				cs.closeReady()
			}
			return
		}
		e.observeReconnect(MetricLabels{Kind: kind.String(), Name: jobType, Group: handlerName})
		// Bound exponent calculation as well as the resulting delay.
		if attempt < 10 {
			attempt++
		}
	}
	if cs != nil {
		cs.set(ConsumerStopped)
		cs.closeReady()
	}
}

// consumeSession owns its workers and intake queue. No new session starts
// until all deliveries accepted by the previous session have finished.
func (e *engine) consumeSession(sub transport.Subscription, handler Handler) error {
	topo := sub.Topology
	kind, jobType, handlerName := topo.Kind, topo.JobType, sub.Group
	control := e.controlFor(consumerKey{kind: kind, name: jobType, group: handlerName})
	ctx, cancel, finish, ok := control.begin(e.ctx)
	if !ok {
		return context.Canceled
	}
	defer finish()
	defer cancel()
	// Keep panic classification independently of context cancellation: a
	// concurrent ordinary failure or transport return must not hide a panic.
	var sessionPanicked atomic.Bool
	failSession := func(err error) {
		if safeIs(err, ErrRecoveredPanic) {
			sessionPanicked.Store(true)
		}
		cancel()
	}

	limits := e.topologyLimits(topo)
	sub.Concurrency = limits.concurrency
	sub.Prefetch = limits.prefetch

	intake := make(chan transport.Delivery, limits.prefetch)
	finishWorkers := e.startWorkers(intake, limits, kind, jobType, handlerName, handler, failSession)
	defer finishWorkers()
	sub.WaitForHandlers = finishWorkers
	deliverFn := e.intakeFunc(ctx, intake, kind, jobType, handlerName)

	err := guardError(panicScopeConsumer, "transport consume", func(record panicRecord) {
		e.recordInfrastructurePanic()
		e.cfg.Logger.ErrorAsync("eventbus: consumer panic recovered",
			"job_type", jobType,
			"handler_name", handlerName,
			"stack", record.Stack,
		)
	}, func() error {
		return e.transport.Consume(ctx, sub, deliverFn)
	})
	cancel()
	// Workers can fail after Consume returns, including during driver cleanup.
	// Join them before inspecting the session result.
	finishWorkers()
	if sessionPanicked.Load() {
		return errors.Join(err, ErrRecoveredPanic)
	}
	return err
}

// startWorkers launches the fixed worker pool for one session. The returned
// function closes intake and joins the workers; it is safe to call repeatedly.
func (e *engine) startWorkers(intake chan transport.Delivery, limits topologyLimits, kind TopologyKind, jobType, handlerName string, handler Handler, failSession func(error)) func() {
	// Each task/subscriber owns a fixed worker pool and a bounded intake queue.
	// A full queue blocks the synchronous transport callback, applying
	// backpressure without creating a goroutine for every delivery.
	var workers sync.WaitGroup
	workers.Add(limits.concurrency)
	for range limits.concurrency {
		go func() {
			defer workers.Done()
			for {
				select {
				case <-e.workerCtx.Done():
					return
				case delivery, ok := <-intake:
					if !ok {
						return
					}
					if e.workerCtx.Err() != nil {
						return
					}
					delivery = withSessionFailure(delivery, failSession)
					panicked := guardCall(panicScopeWorker, "process delivery", func(record panicRecord) {
						e.cfg.Logger.ErrorAsync("eventbus: worker panic recovered",
							"job_type", jobType,
							"handler_name", handlerName,
							"stack", record.Stack,
						)
					}, func() {
						e.processDelivery(kind, jobType, handlerName, handler, delivery, limits.maxAttempts)
					})
					if panicked {
						e.recordInfrastructurePanic()
						failSession(ErrRecoveredPanic)
						return
					}
				}
			}
		}()
	}
	var finishOnce sync.Once
	return func() {
		finishOnce.Do(func() {
			close(intake)
			workers.Wait()
		})
	}
}

// intakeFunc returns the transport callback that hands deliveries to the
// workers, recording saturation when the queue is full.
func (e *engine) intakeFunc(ctx context.Context, intake chan<- transport.Delivery, kind TopologyKind, jobType, handlerName string) func(transport.Delivery) {
	labels := MetricLabels{Kind: kind.String(), Name: jobType, Group: handlerName}
	return func(delivery transport.Delivery) {
		if ctx.Err() != nil {
			return
		}
		select {
		case intake <- delivery:
			return
		default:
		}
		started := time.Now()
		defer func() {
			e.observeSaturation(labels, time.Since(started).Seconds())
		}()
		select {
		case intake <- delivery:
		case <-ctx.Done():
			return
		}
	}
}

func (e *engine) consumerTopology(kind TopologyKind, jobType, handlerName string) Topology {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if kind == TaskTopology {
		return e.taskTopologies[jobType]
	}
	return e.subTopologies[jobType][handlerName]
}

// logSessionEnd logs a finished session at Info for a local cancellation, Warn
// for a failure and Error once failures reach maxConsecutiveSessionFailures.
func (e *engine) logSessionEnd(err error, consecutiveEnds int, jobType, handlerName string) {
	switch {
	case err == nil || errors.Is(err, context.Canceled):
		e.cfg.Logger.InfoAsync("transport consume session ended", "job_type", jobType, "handler_name", handlerName)
	case consecutiveEnds+1 >= maxConsecutiveSessionFailures:
		e.cfg.Logger.ErrorAsync("transport consume session ended", "job_type", jobType, "handler_name", handlerName, "error_type", safeErrorType(err))
	default:
		e.cfg.Logger.WarnAsync("transport consume session ended", "job_type", jobType, "handler_name", handlerName, "error_type", safeErrorType(err))
	}
}
