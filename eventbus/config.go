package eventbus

import (
	"context"
	"fmt"
	"strings"
	"time"
)

// DefaultMaxPayloadBytes bounds the complete serialized EventBus envelope.
const DefaultMaxPayloadBytes = 1024 * 1024

// Config configures the Event Bus.
type Config struct {
	// Namespace is used to segregate topologies for different apps sharing a broker.
	// Default: "eventbus".
	Namespace string

	// Driver is the name of the transport driver to use (e.g., "redis", "kafka", "nats").
	Driver string

	// ProcessTimeout is the maximum time allowed for a single job to process
	// before the context passed to the handler is canceled.
	// A handler that is interrupted must return ctx.Err() (or another error).
	// Returning nil after the deadline is treated as a timeout and the job is
	// retried (error code "handler_returned_after_deadline"), because the work
	// may have been cut short. Skip, Permanent and RetryAfter outcomes returned
	// after the deadline are honored as chosen by the handler.
	// Default: 30s.
	ProcessTimeout time.Duration

	// Concurrency is the maximum number of concurrent workers per job type.
	// Default: 10.
	Concurrency int

	// Prefetch is the maximum number of deliveries buffered per task or
	// subscriber while all workers are busy. It excludes deliveries currently
	// executing in workers.
	// Default: 20.
	Prefetch int

	// MaxAttempts is the total number of permitted handler executions,
	// including the initial execution.
	// Default: 5.
	MaxAttempts int

	// MaxPayloadBytes is the maximum serialized envelope size accepted for
	// publication or processing. A topology can lower or raise this limit.
	// Default: 1 MiB.
	MaxPayloadBytes int

	// MaxTopologies and MaxSubscribers are optional startup planning bounds.
	// Zero leaves the corresponding dimension unlimited for compatibility.
	MaxTopologies  int
	MaxSubscribers int

	// MaxInflightBytes bounds the worst-case memory held by deliveries in this
	// process: the sum over every consumer of (Concurrency + Prefetch) times its
	// MaxPayloadBytes. Start fails with ErrInvalidConfig when the plan exceeds
	// it. It is a plan check on limits, not a runtime meter: real payloads are
	// usually smaller. Zero leaves it unlimited.
	MaxInflightBytes int64

	// RetryPolicy defines how backoff is calculated for retries.
	// Default: ExponentialBackoff.
	RetryPolicy RetryPolicy

	// Logger receives all operational and error logs.
	Logger Logger

	// Metrics receives all operational metrics.
	Metrics Metrics

	// Tracer receives distributed tracing spans.
	Tracer Tracer

	// HandlerAbandonGrace is the extra time after ProcessTimeout before a
	// non-returning handler is considered abandoned. The engine then releases
	// its worker slot, ends the heartbeat and settles the delivery as a timeout
	// (a retry, then the DLQ at MaxAttempts); its concurrency key stays held
	// until the handler goroutine exits, and its late result is discarded. The
	// goroutine itself keeps running, so the handler may still be applying its
	// effect when the retry runs: make handlers idempotent and honour ctx.
	// Default: 10s. Zero uses the default.
	HandlerAbandonGrace time.Duration

	// MaxAbandonedHandlers is the number of abandoned handler goroutines per
	// consumer that tips the bus into degraded state. Zero uses the default (8).
	MaxAbandonedHandlers int

	// SettleRetries is the maximum number of additional settlement attempts
	// after a transient failure before the session is aborted. Zero means no
	// retries (current behaviour). Profile production recommends 2.
	// Re-settlement must be idempotent for the selected driver.
	SettleRetries int

	// ShutdownTimeout is applied to the handler-drain phase of Drain/Stop/Close
	// when the caller's context has no earlier deadline. Zero keeps the current
	// behaviour (blocked only by the caller's context). Profile production
	// requires a value greater than zero.
	ShutdownTimeout time.Duration

	// PanicStormCooldown is the sleep duration after maxConsecutiveConsumerPanics
	// before the consumer goroutine automatically restarts. Zero (default) keeps
	// the current behaviour: the consumer stops permanently (stopped_panic_storm)
	// and must be restarted manually via RestartConsumer.
	PanicStormCooldown time.Duration

	// Reconnect shapes the delay between consumer sessions after a transport
	// failure. Zero fields use the defaults (100ms, 30s, factor 2, jitter on).
	Reconnect ReconnectConfig

	// SettleTimeout bounds one settlement attempt (ack, retry or dead-letter).
	// Default: 5s.
	SettleTimeout time.Duration

	// HeartbeatTimeout bounds one lease heartbeat call. It is further capped by
	// the heartbeat interval. Default: 5s.
	HeartbeatTimeout time.Duration

	// CloseTimeout bounds the transport close that follows a forced shutdown
	// (drain deadline exceeded). Default: 5s.
	CloseTimeout time.Duration

	// PublishTimeout bounds one publish, including the dedupe reservation. The
	// dedupe confirm/abort that follows is bounded by DedupeCleanupTimeout, not
	// by this value. Zero adds no timeout beyond the caller's context. The core
	// never retries a publish: retry belongs to the outbox or the application.
	PublishTimeout time.Duration

	// DedupeTTL is the dedupe reservation lifetime when a publish does not set
	// WithDedupeTTL. Default: 24h.
	DedupeTTL time.Duration

	// DedupeCleanupTimeout bounds the dedupe confirm/abort that runs after a
	// publish, detached from the caller's cancellation. Default: 5s.
	DedupeCleanupTimeout time.Duration

	// Profile is "" (default) or ProfileProduction. The production profile
	// makes Open and Start fail, listing every violation at once, unless:
	// Namespace is not the default; Logger and Metrics are real;
	// MaxTopologies, MaxSubscribers and MaxInflightBytes are positive;
	// ShutdownTimeout > 0 and SettleRetries >= 1; timing findings are clean;
	// no topology uses legacy resource names; the memory driver is not used;
	// and the driver's own checks (replication, retention, bounds) pass.
	Profile string

	// ProfileExceptions deliberately accepts a production-profile violation.
	// The key is the violation code shown in the error (for example
	// "kafka.replication_factor"); the value is the mandatory reason, logged
	// at Warn on every Start. Unknown keys have no effect.
	ProfileExceptions map[string]string

	// DLQErrorDetail controls whether a handler error is described in the
	// dead-letter record: DLQErrorDetailOff (the default, also "") keeps only
	// the fixed error code; DLQErrorDetailRedacted stores the text returned by
	// Redactor, bounded to transport.MaxDLQDetailBytes (512), with invalid
	// UTF-8 and control characters removed. Only errors returned by a handler
	// are described; rejections before the handler (oversize, malformed,
	// poison) keep the fixed code only.
	DLQErrorDetail string

	// Redactor turns a handler error into text that is safe to store in the
	// DLQ and show to operators. Required when DLQErrorDetail is
	// DLQErrorDetailRedacted. It is the only thing keeping secrets and personal
	// data out of the record: return a classification, never err.Error() of an
	// error that may carry payload or credentials. A panic or an empty result
	// stores no detail for that record.
	Redactor func(error) string

	// AdminHook authorizes privileged operator actions (DLQ requeue, redrive and
	// purge, ResetDegraded, Pause, Resume, DrainTopology, RestartConsumer)
	// before they run. count is the number of records affected (-1 if unknown,
	// 0 for controls). A non-nil error, or a panic, denies the action with
	// ErrAdminDenied. nil allows everything. Every action, allowed or not, is
	// logged at Info without payloads or IDs. The hook, not EventBus, decides
	// who the caller is: derive identity from ctx.
	AdminHook func(ctx context.Context, op AdminOp, ref TopologyRef, count int) error
}

// Values for Config.DLQErrorDetail.
const (
	DLQErrorDetailOff      = "off"
	DLQErrorDetailRedacted = "redacted"
)

// ReconnectConfig is the exponential backoff between consumer sessions.
type ReconnectConfig struct {
	Initial time.Duration // default 100ms
	Max     time.Duration // default 30s
	Factor  float64       // default 2; must be >= 1
	// DisableJitter turns off the random spread added to each delay. It is a
	// negative flag so the zero Config keeps jitter on.
	DisableJitter bool
}

const (
	defaultSettleTimeout        = 5 * time.Second
	defaultHeartbeatTimeout     = 5 * time.Second
	defaultCloseTimeout         = 5 * time.Second
	defaultDedupeTTL            = 24 * time.Hour
	defaultDedupeCleanupTimeout = 5 * time.Second
)

func defaultReconnect() ReconnectConfig {
	return ReconnectConfig{Initial: 100 * time.Millisecond, Max: 30 * time.Second, Factor: 2}
}

// DefaultConfig returns a Config with sensible defaults.
func DefaultConfig() Config {
	return Config{
		Namespace:            DefaultNamespace,
		ProcessTimeout:       30 * time.Second,
		Concurrency:          10,
		Prefetch:             20,
		MaxAttempts:          5,
		MaxPayloadBytes:      DefaultMaxPayloadBytes,
		RetryPolicy:          DefaultExponentialBackoff(),
		Logger:               noopLogger{},
		Metrics:              noopMetrics{},
		Tracer:               noopTracer{},
		Reconnect:            defaultReconnect(),
		SettleTimeout:        defaultSettleTimeout,
		HeartbeatTimeout:     defaultHeartbeatTimeout,
		CloseTimeout:         defaultCloseTimeout,
		DedupeTTL:            defaultDedupeTTL,
		DedupeCleanupTimeout: defaultDedupeCleanupTimeout,
	}
}

// defaultDuration rejects a negative duration and replaces zero with def.
func defaultDuration(name string, d *time.Duration, def time.Duration) error {
	if *d < 0 {
		return fmt.Errorf("%w: %s must not be negative", ErrInvalidConfig, name)
	}
	if *d == 0 {
		*d = def
	}
	return nil
}

func (r *ReconnectConfig) validate() error {
	def := defaultReconnect()
	// !(x >= 0) also rejects NaN.
	if r.Initial < 0 || r.Max < 0 || !(r.Factor >= 0) {
		return fmt.Errorf("%w: reconnect initial, max and factor must not be negative", ErrInvalidConfig)
	}
	if r.Initial == 0 {
		r.Initial = def.Initial
	}
	if r.Max == 0 {
		r.Max = def.Max
	}
	if r.Factor == 0 {
		r.Factor = def.Factor
	}
	if r.Max < r.Initial {
		return fmt.Errorf("%w: reconnect max must not be less than initial", ErrInvalidConfig)
	}
	if r.Factor < 1 {
		return fmt.Errorf("%w: reconnect factor must be at least 1", ErrInvalidConfig)
	}
	return nil
}

// Validate checks if the configuration is valid.
func (c *Config) Validate() error {
	if c.Namespace == "" {
		c.Namespace = DefaultNamespace
	} else if strings.TrimSpace(c.Namespace) == "" || c.Namespace != strings.TrimSpace(c.Namespace) {
		return fmt.Errorf("%w: namespace must not be blank or have surrounding whitespace", ErrInvalidConfig)
	}
	if c.Driver != "" && (strings.TrimSpace(c.Driver) == "" || c.Driver != strings.TrimSpace(c.Driver)) {
		return fmt.Errorf("%w: driver must not be blank or have surrounding whitespace", ErrInvalidConfig)
	}
	if c.ProcessTimeout < 0 {
		return fmt.Errorf("%w: process timeout must not be negative", ErrInvalidConfig)
	}
	if c.ProcessTimeout == 0 {
		c.ProcessTimeout = 30 * time.Second
	}
	if c.Concurrency < 0 {
		return fmt.Errorf("%w: concurrency must not be negative", ErrInvalidConfig)
	}
	if c.Concurrency == 0 {
		c.Concurrency = 10
	}
	if c.Prefetch < 0 {
		return fmt.Errorf("%w: prefetch must not be negative", ErrInvalidConfig)
	}
	if c.Prefetch == 0 {
		c.Prefetch = 20
	}
	if c.MaxAttempts < 0 {
		return fmt.Errorf("%w: max attempts must not be negative", ErrInvalidConfig)
	}
	if c.MaxAttempts == 0 {
		c.MaxAttempts = 5
	}
	if c.MaxPayloadBytes < 0 {
		return fmt.Errorf("%w: max payload bytes must not be negative", ErrInvalidConfig)
	}
	if c.MaxPayloadBytes == 0 {
		c.MaxPayloadBytes = DefaultMaxPayloadBytes
	}
	if c.MaxTopologies < 0 || c.MaxSubscribers < 0 {
		return fmt.Errorf("%w: topology and subscriber limits must not be negative", ErrInvalidConfig)
	}
	if c.MaxInflightBytes < 0 {
		return fmt.Errorf("%w: max inflight bytes must not be negative", ErrInvalidConfig)
	}
	if c.RetryPolicy == nil {
		c.RetryPolicy = DefaultExponentialBackoff()
	}
	if v, ok := c.RetryPolicy.(interface{ Validate() error }); ok {
		if err := guardError(panicScopeProvisioning, "validate retry policy", nil, v.Validate); err != nil {
			return fmt.Errorf("%w: retry policy: %w", ErrInvalidConfig, err)
		}
	}
	if c.Logger == nil {
		c.Logger = noopLogger{}
	}
	c.Logger = wrapSafeLogger(c.Logger)
	if c.Metrics == nil {
		c.Metrics = noopMetrics{}
	}
	if c.Tracer == nil {
		c.Tracer = noopTracer{}
	}
	if c.HandlerAbandonGrace == 0 {
		c.HandlerAbandonGrace = 10 * time.Second
	}
	if c.HandlerAbandonGrace < 0 {
		return fmt.Errorf("%w: handler abandon grace must not be negative", ErrInvalidConfig)
	}
	if c.MaxAbandonedHandlers == 0 {
		c.MaxAbandonedHandlers = 8
	}
	if c.MaxAbandonedHandlers < 0 {
		return fmt.Errorf("%w: max abandoned handlers must not be negative", ErrInvalidConfig)
	}
	if c.SettleRetries < 0 {
		return fmt.Errorf("%w: settle retries must not be negative", ErrInvalidConfig)
	}
	if c.ShutdownTimeout < 0 {
		return fmt.Errorf("%w: shutdown timeout must not be negative", ErrInvalidConfig)
	}
	if c.PanicStormCooldown < 0 {
		return fmt.Errorf("%w: panic storm cooldown must not be negative", ErrInvalidConfig)
	}
	if c.PublishTimeout < 0 {
		return fmt.Errorf("%w: publish timeout must not be negative", ErrInvalidConfig)
	}
	if err := c.Reconnect.validate(); err != nil {
		return err
	}
	switch c.DLQErrorDetail {
	case "", DLQErrorDetailOff:
	case DLQErrorDetailRedacted:
		if c.Redactor == nil {
			return fmt.Errorf("%w: DLQErrorDetail %q requires a Redactor", ErrInvalidConfig, DLQErrorDetailRedacted)
		}
	default:
		return fmt.Errorf("%w: unknown DLQErrorDetail %q", ErrInvalidConfig, c.DLQErrorDetail)
	}
	if c.Profile != "" && c.Profile != ProfileProduction {
		return fmt.Errorf("%w: unknown profile %q", ErrInvalidConfig, c.Profile)
	}
	for code, reason := range c.ProfileExceptions {
		if strings.TrimSpace(code) == "" || strings.TrimSpace(reason) == "" {
			return fmt.Errorf("%w: profile exception %q needs a non-blank code and reason", ErrInvalidConfig, code)
		}
	}
	for _, f := range []struct {
		name string
		d    *time.Duration
		def  time.Duration
	}{
		{"settle timeout", &c.SettleTimeout, defaultSettleTimeout},
		{"heartbeat timeout", &c.HeartbeatTimeout, defaultHeartbeatTimeout},
		{"close timeout", &c.CloseTimeout, defaultCloseTimeout},
		{"dedupe ttl", &c.DedupeTTL, defaultDedupeTTL},
		{"dedupe cleanup timeout", &c.DedupeCleanupTimeout, defaultDedupeCleanupTimeout},
	} {
		if err := defaultDuration(f.name, f.d, f.def); err != nil {
			return err
		}
	}
	if c.Profile == ProfileProduction {
		return c.checkProductionConfig()
	}
	return nil
}
