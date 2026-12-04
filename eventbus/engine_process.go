package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func (e *engine) processDelivery(kind TopologyKind, jobType string, handlerName string, handler Handler, delivery transport.Delivery, maxAttempts int) {
	if e.workerCtx.Err() != nil {
		return
	}
	msg := delivery.Message()
	metricsJobType := metricsName(jobType, handlerName)
	labels := MetricLabels{Kind: kind.String(), Name: jobType, Group: handlerName}
	safeMetric(func() { e.cfg.Metrics.IncDequeue(metricsJobType) })
	limits := e.limitsFor(consumerKey{kind: kind, name: jobType, group: handlerName})
	if !e.admitDelivery(limits.maxPayloadBytes, delivery, msg, labels) {
		return
	}
	leaseInterval, hasLease, ok := e.acquireLease(delivery, jobType, labels)
	if !ok {
		return
	}
	env, ok := e.decodeEnvelope(kind, jobType, delivery, msg, labels)
	if !ok {
		return
	}

	job := Job{env: env, deliveryAttempt: delivery.DeliveryAttempt()}
	// The envelope is authoritative: raw broker metadata may be missing or
	// stale. Preserve the original wire payload while restoring all keys.
	msg.ID = env.ID
	msg.Type = env.Type
	msg.OrderingKey = env.OrderingKey
	msg.ConcurrencyKey = env.ConcurrencyKey
	msg.DedupeKey = env.DedupeKey
	msg.Headers = cloneHeaders(env.Headers)
	e.observeQueueAge(labels, env)
	traceCtx, endSpan := safeTraceStart(e.cfg.Tracer, e.workerCtx, "eventbus.process", cloneHeaders(env.Headers))
	defer endSpan()
	delivery = &observedDelivery{Delivery: delivery, message: msg, ctx: traceCtx}
	policy := e.policyFor(consumerKey{kind: kind, name: jobType, group: handlerName})

	currentAttempt, limit, ok := e.guardPoison(delivery, env, job, maxAttempts, labels)
	if !ok {
		return
	}

	run, ok := e.runHandler(traceCtx, delivery, job, handler, policy, hasLease, leaseInterval, limits.processTimeout, jobType, labels)
	if !ok {
		e.observeOutcome(labels, OutcomeAbandoned)
		return
	}
	err := run.err
	safeMetric(func() { e.cfg.Metrics.ObserveDuration(metricsJobType, run.duration) })
	if run.heartbeatFailed {
		e.observeOutcome(labels, OutcomeLeaseLost)
		return
	}
	// Forced shutdown leaves the source unsettled for broker redelivery, even
	// when a handler ignores cancellation and later returns success.
	if e.workerCtx.Err() != nil {
		e.observeOutcome(labels, OutcomeShutdown)
		return
	}

	plan := decide(err, currentAttempt, limit, e.cfg.RetryPolicy, time.Now())
	e.attachDetail(&plan.decision, err)
	if plan.logHandlerError {
		e.cfg.Logger.ErrorAsync("eventbus: job handler returned error",
			"job_id", job.ID(),
			"type", jobType,
			"attempt", currentAttempt,
			"error_code", safeErrorCode(err),
		)
	}
	if plan.retryPolicyErr != nil {
		e.cfg.Logger.ErrorAsync("eventbus: retry policy failed", "job_id", job.ID(), "error_code", safeErrorCode(plan.retryPolicyErr))
	}
	decision, ok := e.prepareRetry(plan.decision, env, msg, currentAttempt, job.ID())
	if !ok {
		e.observeOutcome(labels, OutcomeEncodeError)
		return // leave un-acked, let transport redeliver
	}
	// For retries the transport must durably publish the retry before
	// acknowledging the source.
	if e.settleDelivery(delivery, decision, labels, job.ID()) {
		e.observeOutcome(labels, plan.outcome(run))
	}
}

// attachDetail stores the application's redacted description of a handler error
// on a dead-letter decision. It is the only place Config.Redactor runs, so
// drivers never see the error. The result is sanitized and bounded here; a
// panicking or empty Redactor means no detail, never a failed settlement.
func (e *engine) attachDetail(decision *transport.Decision, err error) {
	if e.cfg.DLQErrorDetail != DLQErrorDetailRedacted || e.cfg.Redactor == nil ||
		err == nil || decision.Kind != transport.DecisionDeadLetter {
		return
	}
	detail, rerr := guardValue(panicScopeHandler, "dlq redactor", nil, func() (string, error) {
		return e.cfg.Redactor(err), nil
	})
	if rerr != nil {
		e.cfg.Logger.ErrorAsync("eventbus: DLQ redactor panicked", "error_code", "redactor_panic")
		return
	}
	decision.Detail = transport.SanitizeDLQDetail(detail)
}

// prepareRetry stamps the next attempt into the envelope and attaches the
// re-encoded message to a retry decision. Other decisions pass through.
func (e *engine) prepareRetry(decision transport.Decision, env *Envelope, msg transport.Message, currentAttempt int, jobID string) (transport.Decision, bool) {
	if decision.Kind != transport.DecisionRetry {
		return decision, true
	}
	env.Attempt = currentAttempt + 1
	env.RunAt = decision.RetryAt.UnixMilli()
	nextPayload, err := json.Marshal(env)
	if err != nil {
		// Not the error text: json's message quotes the first offending payload byte.
		e.cfg.Logger.ErrorAsync("failed to encode envelope for retry", "id", jobID, "error_type", safeErrorType(err))
		return decision, false
	}
	nextMsg := msg
	nextMsg.Payload = nextPayload
	nextMsg.Headers = cloneHeaders(env.Headers)
	decision.Next = nextMsg
	return decision, true
}

// rejectToDLQ settles a delivery that failed validation before any handler
// ran. Reason and ErrorCode are the same sanitized code.
func (e *engine) rejectToDLQ(delivery transport.Delivery, reason, outcome string, cause error, attempts int, labels MetricLabels, id string) {
	if e.settleDelivery(delivery, transport.Decision{
		Kind:      transport.DecisionDeadLetter,
		Reason:    reason,
		Cause:     cause,
		ErrorCode: reason,
		Attempts:  attempts,
		FailedAt:  time.Now(),
	}, labels, id) {
		e.observeOutcome(labels, outcome)
	}
}

// admitDelivery rejects oversized payloads before any decoding.
func (e *engine) admitDelivery(maxPayloadBytes int, delivery transport.Delivery, msg transport.Message, labels MetricLabels) bool {
	if len(msg.Payload) <= maxPayloadBytes {
		return true
	}
	err := payloadTooLargeError(len(msg.Payload), maxPayloadBytes)
	e.cfg.Logger.ErrorAsync("eventbus: oversized envelope, sending to DLQ", "id", msg.ID, "size", len(msg.Payload), "max", maxPayloadBytes)
	e.rejectToDLQ(delivery, "payload_too_large", OutcomeOversize, err, delivery.DeliveryAttempt(), labels, msg.ID)
	return false
}

// acquireLease performs the first heartbeat for lease-based deliveries. A
// false ok means the delivery must be dropped without settlement.
func (e *engine) acquireLease(delivery transport.Delivery, jobType string, labels MetricLabels) (leaseInterval time.Duration, hasLease, ok bool) {
	lease, hasLease := delivery.(transport.LeaseDelivery)
	if !hasLease {
		return 0, false, true
	}
	leaseInterval = lease.HeartbeatInterval()
	opCtx, cancel := context.WithTimeout(e.workerCtx, min(e.cfg.HeartbeatTimeout, leaseInterval))
	err := guardError(panicScopeHeartbeat, "initial delivery heartbeat", func(record panicRecord) {
		e.recordInfrastructurePanic()
		if canceler, ok := delivery.(sessionCanceler); ok {
			canceler.failSession(ErrRecoveredPanic)
		}
		e.cfg.Logger.ErrorAsync("eventbus: heartbeat panic recovered", "job_type", jobType, "stack", record.Stack)
	}, func() error {
		return delivery.Heartbeat(opCtx)
	})
	cancel()
	if err != nil {
		if canceler, ok := delivery.(sessionCanceler); ok {
			canceler.failSession(err)
		}
		e.cfg.Logger.WarnAsync("delivery lease unavailable before processing", "error_type", safeErrorType(err))
		e.observeOutcome(labels, OutcomeLeaseLost)
		return leaseInterval, hasLease, false
	}
	return leaseInterval, hasLease, true
}

// decodeEnvelope decodes and route-validates the payload, dead-lettering it
// when either step fails.
func (e *engine) decodeEnvelope(kind TopologyKind, jobType string, delivery transport.Delivery, msg transport.Message, labels MetricLabels) (*Envelope, bool) {
	env, err := e.codec.Decode(msg.Payload)
	if err != nil {
		e.cfg.Logger.ErrorAsync("failed to decode envelope, sending to DLQ", "id", msg.ID, "error_code", "decode_error")
		e.rejectToDLQ(delivery, "decode_error", OutcomeDecodeError, err, delivery.DeliveryAttempt(), labels, msg.ID)
		return nil, false
	}
	if reason, validationErr := validateEnvelopeRoute(env, kind, jobType); validationErr != nil {
		e.cfg.Logger.ErrorAsync("invalid envelope, sending to DLQ", "id", msg.ID, "reason", reason)
		e.rejectToDLQ(delivery, reason, OutcomeDecodeError, nil, delivery.DeliveryAttempt(), labels, msg.ID)
		return nil, false
	}
	return env, true
}

// guardPoison reconciles the envelope attempt with the broker delivery count
// and dead-letters messages already past their attempt limit.
func (e *engine) guardPoison(delivery transport.Delivery, env *Envelope, job Job, maxAttempts int, labels MetricLabels) (currentAttempt, limit int, ok bool) {
	currentAttempt = job.Attempt()
	if delivery.DeliveryAttempt() > currentAttempt {
		currentAttempt = delivery.DeliveryAttempt()
		env.Attempt = currentAttempt
	}

	limit = job.MaxAttempts()
	if maxAttempts > 0 {
		limit = maxAttempts
	}
	env.MaxAttempts = limit

	if currentAttempt > limit {
		e.cfg.Logger.WarnAsync("poison message detected, max attempts exceeded", "id", job.ID(), "count", currentAttempt)
		e.rejectToDLQ(delivery, "poison_message", OutcomePoison, errors.New("max attempts exceeded"), currentAttempt, labels, job.ID())
		return currentAttempt, limit, false
	}
	return currentAttempt, limit, true
}

type handlerRun struct {
	err             error
	duration        float64
	heartbeatFailed bool
	panicked        bool
	timedOut        bool
}

// runHandler owns every resource tied to one handler execution (heartbeat
// goroutine, concurrency key, timeout context). They are released before it
// returns. ok is false when policy.wait was aborted; nothing is settled then.
//
// The handler runs in its own goroutine so an unresponsive handler cannot hold
// the worker slot past ProcessTimeout + HandlerAbandonGrace. When the grace
// period expires the worker returns with ok=true and a timeout error
// (errHandlerAbandoned) so processDelivery settles the delivery like any other
// timeout; the handler goroutine is left running and its result is discarded.
func (e *engine) runHandler(traceCtx context.Context, delivery transport.Delivery, job Job, handler Handler, policy *processingPolicy, hasLease bool, leaseInterval, processTimeout time.Duration, jobType string, labels MetricLabels) (run handlerRun, ok bool) {
	// Rate/key waits keep the lease alive but do not consume handler timeout.
	executionCtx := traceCtx
	executionCancel := context.CancelFunc(noopRelease)
	var heartbeatDone chan struct{}
	var failed atomic.Bool
	if hasLease {
		executionCtx, executionCancel = context.WithCancel(traceCtx)
		heartbeatDone = e.startHeartbeat(executionCtx, executionCancel, delivery, job, jobType, leaseInterval, processTimeout, &failed)
		defer func() {
			executionCancel()
			<-heartbeatDone
		}()
	}
	keyWaitStart := time.Now()
	releaseKey, err := policy.wait(executionCtx, job.env.ConcurrencyKey)
	if err != nil {
		e.cfg.Logger.DebugAsync("eventbus: policy wait aborted",
			"job_id", job.ID(),
			"type", jobType,
			"error_type", safeErrorType(err),
		)
		e.observePolicyWaitAborted(labels)
		return handlerRun{}, false
	}
	if job.env.ConcurrencyKey != "" {
		e.observeKeyWait(labels, time.Since(keyWaitStart).Seconds())
	}
	// The concurrency key must outlive this function when the handler is
	// abandoned: the goroutine watcher below releases it once the handler really
	// exits, so two executions of one key never overlap while a hung one runs.
	// releaseKey is idempotent (acquire wraps it in sync.Once).
	handedOff := false
	defer func() {
		if !handedOff {
			releaseKey()
		}
	}()

	// Execution context with timeout begins only when the handler can start.
	procCtx, procCancel := context.WithTimeout(executionCtx, processTimeout)
	defer procCancel()

	type result struct {
		err      error
		duration float64
	}
	done := make(chan result, 1)
	start := time.Now()
	go func() {
		handlerErr := invokeHandler(procCtx, job, handler, e.cfg.Logger)
		done <- result{err: handlerErr, duration: time.Since(start).Seconds()}
	}()

	grace := e.cfg.HandlerAbandonGrace
	if grace <= 0 {
		grace = 10 * time.Second
	}
	graceTimer := time.NewTimer(processTimeout + grace)
	defer graceTimer.Stop()

	select {
	case res := <-done:
		// Normal path: handler returned within the grace period.
		panicked := safeIs(res.err, ErrHandlerPanic)
		timedOut := errors.Is(procCtx.Err(), context.DeadlineExceeded) && !handlerChoseOutcome(res.err)
		classified := e.classifyHandlerResult(procCtx, res.err, labels)
		if hasLease {
			executionCancel()
			<-heartbeatDone
		}
		return handlerRun{err: classified, duration: res.duration, heartbeatFailed: failed.Load(), panicked: panicked, timedOut: timedOut}, true

	case <-graceTimer.C:
		// Watchdog path: the handler ignored cancellation past the grace deadline.
		// Go cannot stop its goroutine, so stop waiting for it: the heartbeat ends,
		// the worker slot is released, and the delivery is settled as a timeout
		// (retry, then DLQ at MaxAttempts). Leaving it unsettled would keep the
		// resource it holds (a Redis permit, a Kafka partition) and stop
		// consumption once enough handlers hang (measured by the chaos soak).
		// The goroutine's own result is discarded below.
		e.abandonHandler(jobType, job.ID(), executionCancel)
		e.observeHandlerFailure(labels, "timeout")
		handedOff = true
		go func() {
			// Drain the goroutine result when it eventually returns, then free
			// the concurrency key it kept so two runs of one key never overlap.
			<-done
			e.abandonedHandlerExited()
			releaseKey()
		}()
		return handlerRun{err: errHandlerAbandoned, duration: time.Since(start).Seconds(), heartbeatFailed: failed.Load(), timedOut: true}, true
	}
}

func (e *engine) startHeartbeat(executionCtx context.Context, executionCancel context.CancelFunc, delivery transport.Delivery, job Job, jobType string, leaseInterval, processTimeout time.Duration, heartbeatFailed *atomic.Bool) chan struct{} {
	heartbeatDone := make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		completed := false
		defer func() {
			if completed {
				return
			}
			_ = recover()
			heartbeatFailed.Store(true)
			e.recordInfrastructurePanic()
			executionCancel()
			if canceler, ok := delivery.(sessionCanceler); ok {
				canceler.failSession(ErrRecoveredPanic)
			}
			e.cfg.Logger.ErrorAsync("eventbus: heartbeat panic recovered", "job_type", jobType, "id", job.ID(), "stack", capturePanicStack(4))
		}()
		e.heartbeatLoop(executionCtx, delivery, jobType, job.ID(), leaseInterval, processTimeout, func() {
			heartbeatFailed.Store(true)
			executionCancel()
			if canceler, ok := delivery.(sessionCanceler); ok {
				canceler.failSession(transport.ErrLeaseLost)
			}
		})
		completed = true
	}()
	return heartbeatDone
}

// classifyHandlerResult records panic/timeout metrics and maps a result that
// arrives after ProcessTimeout to the matching timeout error.
func (e *engine) classifyHandlerResult(procCtx context.Context, err error, labels MetricLabels) error {
	if safeIs(err, ErrHandlerPanic) {
		e.observeHandlerFailure(labels, "panic")
		e.traceOutcome(procCtx, "handler.panic", "panic")
	}
	if errors.Is(procCtx.Err(), context.DeadlineExceeded) && !handlerChoseOutcome(err) {
		e.observeHandlerFailure(labels, "timeout")
		e.traceOutcome(procCtx, "handler.timeout", "timeout")
		if err == nil {
			return errReturnedAfterDeadline
		}
		return context.DeadlineExceeded
	}
	return err
}

// settlementPlan is the outcome of decide. For retries, Decision.Next is
// filled in by the caller once the next envelope is encoded.
type settlementPlan struct {
	decision        transport.Decision
	logHandlerError bool
	retryPolicyErr  error
}

// decide maps a handler result to a settlement decision. It performs no I/O
// and no logging; the retry policy is the only external code it calls.
func decide(err error, attempt, limit int, retryPolicy RetryPolicy, now time.Time) settlementPlan {
	if err == nil {
		return settlementPlan{decision: transport.Decision{Kind: transport.DecisionAck}}
	}
	if _, ok := safeAs[*SkipError](err); ok {
		return settlementPlan{decision: transport.Decision{Kind: transport.DecisionAck}}
	}
	plan := settlementPlan{logHandlerError: true}
	if _, ok := safeAs[*PermanentError](err); ok {
		plan.decision = transport.Decision{
			Kind:      transport.DecisionDeadLetter,
			Reason:    "permanent_error",
			ErrorCode: "permanent_error",
			Attempts:  attempt,
			FailedAt:  now,
		}
		return plan
	}
	if attempt >= limit {
		plan.decision = transport.Decision{
			Kind:      transport.DecisionDeadLetter,
			Reason:    "max_attempts_exceeded",
			Cause:     err,
			ErrorCode: safeErrorCode(err),
			Attempts:  attempt,
			FailedAt:  now,
		}
		return plan
	}

	retryCause := err
	backoff := time.Duration(0)
	if retryAfterErr, ok := safeAs[*RetryAfterError](err); ok {
		backoff = normalizeRetryDelay(retryAfterErr.After)
	} else {
		backoff, plan.retryPolicyErr = safeRetryBackoff(retryPolicy, attempt)
	}
	if plan.retryPolicyErr != nil {
		backoff = 0
		retryCause = plan.retryPolicyErr
	}
	plan.decision = transport.Decision{
		Kind:      transport.DecisionRetry,
		RetryAt:   now.Add(backoff),
		Cause:     retryCause,
		ErrorCode: safeErrorCode(retryCause),
		Attempts:  attempt,
	}
	return plan
}

// outcome names how the handler result was settled. A timeout keeps its
// own outcome even though it settles as a retry or dead letter.
func (p settlementPlan) outcome(run handlerRun) string {
	switch {
	case run.timedOut:
		return OutcomeTimeout
	case run.panicked:
		return OutcomePanic
	case run.err == nil:
		return OutcomeSuccess
	}
	if _, ok := safeAs[*SkipError](run.err); ok {
		return OutcomeSkip
	}
	switch p.decision.Kind {
	case transport.DecisionRetry:
		return OutcomeRetry
	case transport.DecisionDeadLetter:
		if p.decision.Reason == "permanent_error" {
			return OutcomePermanent
		}
		return OutcomeExhausted
	}
	return OutcomeSuccess
}

// settleDelivery reports whether the settlement was confirmed.
func (e *engine) settleDelivery(delivery transport.Delivery, decision transport.Decision, labels MetricLabels, jobID string) bool {
	metricsJobType := labels.legacyName()
	if e.workerCtx.Err() != nil {
		return false
	}
	// Intake cancellation does not interrupt settlement; forced worker
	// cancellation does. Drivers must never ACK after a failed durable transfer.
	parent := e.workerCtx
	var carrier Headers
	if observed, ok := delivery.(*observedDelivery); ok {
		parent = observed.ctx
		source := observed.Message()
		decision.Source = &source
		carrier = cloneHeaders(source.Headers)
	} else {
		carrier = cloneHeaders(delivery.Message().Headers)
	}
	spanCtx, endSpan := safeTraceStart(e.cfg.Tracer, parent, settlementSpanName(decision.Kind), carrier)
	defer endSpan()

	decision.Reason, decision.ErrorCode = transport.NormalizeDecisionMetadata(decision)

	maxTries := 1 + e.cfg.SettleRetries
	// Non-retryable sentinel errors; retrying would be unsafe or meaningless.
	isNonRetryable := func(err error) bool {
		return errors.Is(err, transport.ErrDeliverySettled) ||
			errors.Is(err, transport.ErrLeaseLost) ||
			errors.Is(err, transport.ErrInvalidDecision) ||
			e.workerCtx.Err() != nil
	}

	var err error
	for attempt := range maxTries {
		opCtx, cancel := context.WithTimeout(spanCtx, e.cfg.SettleTimeout)
		started := time.Now()
		err = guardError(panicScopeSettlement, "delivery settlement", func(record panicRecord) {
			e.recordInfrastructurePanic()
			if canceler, ok := delivery.(sessionCanceler); ok {
				canceler.failSession(ErrRecoveredPanic)
			}
			e.cfg.Logger.ErrorAsync("eventbus: settlement panic recovered",
				"job_id", jobID,
				"decision", decision.Kind.String(),
				"stack", record.Stack,
			)
		}, func() error {
			return delivery.Settle(opCtx, decision)
		})
		elapsed := time.Since(started).Seconds()
		cancel()

		outcome := "success"
		if err != nil {
			outcome = "error"
		}
		e.observeSettlement(labels, decision.Kind.String(), outcome, elapsed)
		e.traceSettlement(opCtx, decision.Kind.String(), outcome)

		if err == nil {
			safeMetric(func() { e.cfg.Metrics.IncComplete(metricsJobType, decision.Kind.String()) })
			return true
		}
		if isNonRetryable(err) || attempt == maxTries-1 {
			break
		}
		// Brief backoff before retry: 50ms, 200ms, … capped at 500ms.
		// The settle-retry backoff is fixed and not configurable.
		delay := time.Duration(50*(1<<attempt)) * time.Millisecond
		if delay > 500*time.Millisecond {
			delay = 500 * time.Millisecond
		}
		e.cfg.Logger.WarnAsync("eventbus: delivery settlement failed, retrying",
			"job_id", jobID,
			"decision", decision.Kind.String(),
			"attempt", attempt+1,
			"error_type", safeErrorType(err),
		)
		timer := time.NewTimer(delay)
		select {
		case <-e.workerCtx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}

	// Never repeat an uncertain terminal operation on this delivery. End
	// intake so driver cleanup can recover unsettled sources and permits.
	if canceler, ok := delivery.(sessionCanceler); ok {
		canceler.failSession(err)
	}
	e.cfg.Logger.ErrorAsync("eventbus: delivery settlement failed",
		"job_id", jobID,
		"decision", decision.Kind.String(),
		"reason", decision.Reason,
		"error_type", safeErrorType(err),
	)
	return false
}

func settlementSpanName(kind transport.DecisionKind) string {
	switch kind {
	case transport.DecisionAck:
		return "eventbus.settle.ack"
	case transport.DecisionRetry:
		return "eventbus.settle.retry"
	case transport.DecisionDeadLetter:
		return "eventbus.settle.dlq"
	default:
		return "eventbus.settle.unknown"
	}
}

// heartbeatIntervalFor is processTimeout/3, at least one second. A lease
// driver may lower it further (see heartbeatLoop).
func heartbeatIntervalFor(processTimeout time.Duration) time.Duration {
	return max(processTimeout/3, time.Second)
}

func (e *engine) heartbeatLoop(ctx context.Context, delivery transport.Delivery, jobType, jobID string, leaseInterval, processTimeout time.Duration, leaseFailed func()) {
	interval := heartbeatIntervalFor(processTimeout)
	if leaseInterval > 0 {
		interval = min(interval, leaseInterval)
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			// Extend visibility timeout
			opCtx, cancel := context.WithTimeout(ctx, min(e.cfg.HeartbeatTimeout, interval))
			if err := delivery.Heartbeat(opCtx); err != nil {
				// Normal handler completion cancels procCtx and any heartbeat request
				// already in flight. That cancellation is not a lease failure and must
				// not suppress settlement of the completed handler result.
				if ctx.Err() != nil {
					cancel()
					return
				}
				e.cfg.Logger.WarnAsync("failed to extend delivery heartbeat", "job_type", jobType, "id", jobID, "error_type", safeErrorType(err))
				if leaseInterval > 0 {
					cancel()
					leaseFailed()
					return
				}
			}
			cancel()
		}
	}
}
