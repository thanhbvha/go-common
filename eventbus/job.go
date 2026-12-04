package eventbus

import (
	"context"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"encoding/json"
)

// Headers map for propagating tracing, metadata, etc.
type Headers map[string]string

// Envelope represents the internal wire format v3 for all jobs.
// It uses json.RawMessage for the Payload to preserve large int64 precision.
type Envelope struct {
	V              int             `json:"v"`                         // version, always 3 for newly encoded messages
	ID             string          `json:"id"`                        // unique job ID
	Kind           TopologyKind    `json:"kind"`                      // task or event topology
	Type           string          `json:"type"`                      // job type name
	Payload        json.RawMessage `json:"payload"`                   // raw json payload
	Attempt        int             `json:"attempt"`                   // current attempt (1-indexed)
	MaxAttempts    int             `json:"max_attempts"`              // total permitted handler executions
	CreatedAt      int64           `json:"created_at"`                // creation time in unix milliseconds
	RunAt          int64           `json:"run_at"`                    // scheduled run time in unix milliseconds
	OrderingKey    string          `json:"ordering_key,omitempty"`    // optional broker partition/ordering key
	ConcurrencyKey string          `json:"concurrency_key,omitempty"` // optional process-local admission key
	DedupeKey      string          `json:"dedupe_key,omitempty"`      // optional deduplication key
	DedupeTTL      int64           `json:"dedupe_ttl_ns,omitempty"`   // reservation lifetime in nanoseconds
	Headers        Headers         `json:"headers,omitempty"`         // optional headers (e.g. traceparent)
	legacy         bool
}

// Job is the public interface for handlers to access job context and payload.
type Job struct {
	env             *Envelope
	deliveryAttempt int // broker delivery count of this message, set by the engine
}

// ID returns the unique identifier for this job.
func (j *Job) ID() string { return j.env.ID }

// Type returns the job type.
func (j *Job) Type() string { return j.env.Type }

// Kind returns whether this job belongs to a task or event topology.
func (j *Job) Kind() TopologyKind { return j.env.Kind }

// Attempt returns the current 1-indexed handler attempt.
func (j *Job) Attempt() int { return j.env.Attempt }

// MaxAttempts returns the total number of permitted handler executions.
func (j *Job) MaxAttempts() int { return j.env.MaxAttempts }

// Decode unmarshals the raw JSON payload into the provided value `v`.
// Because we use json.RawMessage, large int64 IDs (>2^53) are decoded exactly
// without float64 precision loss.
func (j *Job) Decode(v any) error {
	return json.Unmarshal(j.env.Payload, v)
}

// Header returns the value of the header with the given key, or empty string.
func (j *Job) Header(key string) string {
	if j.env.Headers == nil {
		return ""
	}
	return j.env.Headers[key]
}

// CreatedAt returns when the message was first published. It is preserved across
// retries. It is the zero time for a legacy v2 envelope, which carries none.
func (j *Job) CreatedAt() time.Time { return millisToTime(j.env.CreatedAt) }

// RunAt returns when this attempt was scheduled to run: the WithDelay/WithRunAt
// time on the first attempt, the retry time on later ones. It is the zero time
// when the message was due immediately.
func (j *Job) RunAt() time.Time { return millisToTime(j.env.RunAt) }

// DeliveryAttempt returns how many times the broker has delivered this message,
// including the current one. It differs from Attempt, the logical attempt
// counter, which only a handler failure advances: a redelivery after a crash,
// lost lease or rebalance raises DeliveryAttempt without a new handler failure
// (the engine raises the effective Attempt to match, so poison messages still
// stop). It is whatever the driver reports and is not clamped. Redis, NATS and
// Memory count broker deliveries; Kafka has no such counter and reports the
// envelope attempt instead, so use it as a diagnostic, not across drivers.
func (j *Job) DeliveryAttempt() int { return j.deliveryAttempt }

// Headers returns a copy of the message headers (nil when there are none), so a
// handler can read or edit it without touching the job.
func (j *Job) Headers() Headers { return cloneHeaders(j.env.Headers) }

func millisToTime(ms int64) time.Time {
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms)
}

// JobOptions are used when enqueuing a job.
type JobOptions struct {
	MessageID      string
	Delay          time.Duration
	RunAt          time.Time
	OrderingKey    string
	ConcurrencyKey string
	DedupeKey      string
	DedupeTTL      time.Duration
	Headers        Headers
	messageIDSet   bool
}

// JobOption is a functional option for customizing JobOptions.
type JobOption func(*JobOptions)

const MaxBatchJobs = 1000

// PublicationResult identifies one durably accepted logical publication.
type PublicationResult struct {
	ID        string `json:"id"`
	Duplicate bool   `json:"duplicate,omitempty"`
}

// BatchPublicationResult contains the accepted prefix in input order.
type BatchPublicationResult struct {
	Results []PublicationResult `json:"results"`
}

// BatchJob is one task publication in EnqueueBatch.
type BatchJob struct {
	Payload any
	Options []JobOption
}

// BatchError reports the first failed item in a non-atomic batch. Items before
// Index may already be durable; items at and after Index were not all accepted.
type BatchError struct {
	Index int
	Err   error
}

func (e *BatchError) Error() string {
	return fmt.Sprintf("eventbus: batch item %d: %v", e.Index, e.Err)
}

func (e *BatchError) Unwrap() error { return e.Err }

func applyJobOptions(options *JobOptions, opts []JobOption) error {
	for _, opt := range opts {
		if opt == nil {
			return fmt.Errorf("%w: nil job option", ErrInvalidOption)
		}
		opt(options)
	}
	if options.Delay < 0 {
		return fmt.Errorf("%w: delay must not be negative", ErrInvalidOption)
	}
	if options.Delay > 0 && !options.RunAt.IsZero() {
		return fmt.Errorf("%w: delay and run-at cannot both be set", ErrInvalidOption)
	}
	if options.DedupeTTL < 0 {
		return fmt.Errorf("%w: dedupe TTL must not be negative", ErrInvalidOption)
	}
	if options.DedupeTTL > 0 && options.DedupeKey == "" {
		return fmt.Errorf("%w: dedupe TTL requires a dedupe key", ErrInvalidOption)
	}
	if options.messageIDSet {
		if err := validateMessageID(options.MessageID); err != nil {
			return err
		}
	}
	if len(options.OrderingKey) > maxEnvelopeKeyBytes || len(options.ConcurrencyKey) > maxEnvelopeKeyBytes || len(options.DedupeKey) > maxEnvelopeKeyBytes {
		return fmt.Errorf("%w: ordering, concurrency, and dedupe keys must not exceed %d bytes", ErrInvalidOption, maxEnvelopeKeyBytes)
	}
	for key := range options.Headers {
		if strings.TrimSpace(key) == "" || key != strings.TrimSpace(key) {
			return fmt.Errorf("%w: header key %q is blank or malformed", ErrInvalidOption, key)
		}
	}
	return nil
}

func validateMessageID(id string) error {
	if id == "" || len(id) > maxEnvelopeIDBytes || !utf8.ValidString(id) || id != strings.TrimSpace(id) {
		return fmt.Errorf("%w: message ID is empty or malformed", ErrInvalidOption)
	}
	for _, r := range id {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%w: message ID contains control characters", ErrInvalidOption)
		}
	}
	return nil
}

// WithMessageID sets a stable caller-supplied logical EventBus ID. It does not
// provide portable duplicate suppression; combine it with WithDedupeKey when
// producer retries must resolve to one accepted publication.
func WithMessageID(id string) JobOption {
	return func(o *JobOptions) {
		o.MessageID = id
		o.messageIDSet = true
	}
}

func WithDelay(d time.Duration) JobOption {
	return func(o *JobOptions) { o.Delay = d }
}

func WithRunAt(t time.Time) JobOption {
	return func(o *JobOptions) { o.RunAt = t }
}

func WithOrderingKey(key string) JobOption {
	return func(o *JobOptions) {
		o.OrderingKey = key
		o.ConcurrencyKey = key
	}
}

// WithBrokerOrderingKey selects broker partition/ordering metadata without
// changing process-local keyed admission.
func WithBrokerOrderingKey(key string) JobOption {
	return func(o *JobOptions) { o.OrderingKey = key }
}

// WithConcurrencyKey selects process-local keyed admission independently of
// broker ordering support.
func WithConcurrencyKey(key string) JobOption {
	return func(o *JobOptions) { o.ConcurrencyKey = key }
}

func WithDedupeKey(key string) JobOption {
	return func(o *JobOptions) { o.DedupeKey = key }
}

// WithDedupeTTL sets how long the deduplication reservation remains active.
// A zero value retains the compatibility default of 24 hours.
func WithDedupeTTL(ttl time.Duration) JobOption {
	return func(o *JobOptions) { o.DedupeTTL = ttl }
}

func WithHeader(key, val string) JobOption {
	return func(o *JobOptions) {
		if o.Headers == nil {
			o.Headers = make(Headers)
		}
		o.Headers[key] = val
	}
}

// Handler is the signature for job processing functions.
type Handler func(ctx context.Context, job Job) error
