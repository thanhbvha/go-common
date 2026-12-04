package eventbus

import (
	"fmt"

	"encoding/json"
	"github.com/google/uuid"
)

// Codec handles serialization and deserialization of Envelopes.
type Codec struct {
	clock Clock
}

func NewCodec(clock Clock) *Codec {
	if clock == nil {
		clock = realClock{}
	}
	return &Codec{clock: clock}
}

// EncodeTopology builds an Envelope v3 and serializes it to JSON.
func (c *Codec) EncodeTopology(kind TopologyKind, jobType string, payload any, maxAttemptsDefault int, opts ...JobOption) ([]byte, *Envelope, error) {
	env, err := c.buildEnvelope(kind, jobType, payload, maxAttemptsDefault, opts...)
	if err != nil {
		return nil, nil, err
	}
	data, err := json.Marshal(env)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to encode envelope: %w", err)
	}
	return data, env, nil
}

func (c *Codec) buildEnvelope(kind TopologyKind, jobType string, payload any, maxAttemptsDefault int, opts ...JobOption) (*Envelope, error) {
	if err := validateName("topology name", jobType); err != nil {
		return nil, err
	}
	if kind != TaskTopology && kind != EventTopology {
		return nil, fmt.Errorf("%w: unknown topology kind %d", ErrInvalidOption, kind)
	}
	if maxAttemptsDefault < 0 {
		return nil, fmt.Errorf("%w: max attempts must not be negative", ErrInvalidOption)
	}
	options := &JobOptions{}
	if err := applyJobOptions(options, opts); err != nil {
		return nil, err
	}

	rawPayload, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal payload: %w", err)
	}

	now := c.clock.Now()

	runAt := int64(0)
	if !options.RunAt.IsZero() {
		runAt = options.RunAt.UnixMilli()
	} else if options.Delay > 0 {
		runAt = now.Add(options.Delay).UnixMilli()
	}

	maxAttempts := max(maxAttemptsDefault, 1)
	messageID := uuid.NewString()
	if options.messageIDSet {
		messageID = options.MessageID
	}

	env := &Envelope{
		V:              3,
		ID:             messageID,
		Kind:           kind,
		Type:           jobType,
		Payload:        json.RawMessage(rawPayload),
		Attempt:        1,
		MaxAttempts:    maxAttempts,
		CreatedAt:      now.UnixMilli(),
		RunAt:          runAt,
		OrderingKey:    options.OrderingKey,
		ConcurrencyKey: options.ConcurrencyKey,
		DedupeKey:      options.DedupeKey,
		DedupeTTL:      int64(options.DedupeTTL),
		Headers:        options.Headers,
	}

	return env, nil
}

// Decode parses v3 envelopes and normalizes legacy v2 envelopes to v3
// attempt semantics.
//
// The common case (a valid v3 envelope) takes one pass. Anything else takes
// the two-pass path that first reads only the version, so the result and the
// error text for every input are exactly what they were before the fast path
// (TestDecodeMatchesReference pins that against a copy of the old code).
func (c *Codec) Decode(data []byte) (*Envelope, error) {
	var env Envelope
	if err := json.Unmarshal(data, &env); err == nil {
		switch env.V {
		case 2:
			return decodeLegacy(data)
		default:
			return checkVersion(&env)
		}
	}
	// Syntax and type errors: re-run the original path so the version is read
	// first and the error comes from the same struct as before.
	return decodeSlow(data)
}

// decodeSlow is the original two-pass decoder.
func decodeSlow(data []byte) (*Envelope, error) {
	var version struct {
		V int `json:"v"`
	}
	if err := json.Unmarshal(data, &version); err != nil {
		return nil, fmt.Errorf("failed to decode envelope: %w", err)
	}
	if version.V == 2 {
		return decodeLegacy(data)
	}

	var env Envelope
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, fmt.Errorf("failed to decode envelope: %w", err)
	}
	return checkVersion(&env)
}

func decodeLegacy(data []byte) (*Envelope, error) {
	var legacy struct {
		Envelope
		MaxRetry int `json:"max_retry"`
	}
	if err := json.Unmarshal(data, &legacy); err != nil {
		return nil, fmt.Errorf("failed to decode envelope: %w", err)
	}
	legacy.V = 3
	legacy.Kind = TaskTopology
	legacy.Attempt++
	legacy.MaxAttempts = max(legacy.MaxRetry, 1)
	legacy.legacy = true
	return &legacy.Envelope, nil
}

func checkVersion(env *Envelope) (*Envelope, error) {
	switch env.V {
	case 3:
		if env.Attempt < 1 {
			return nil, fmt.Errorf("invalid envelope attempt: %d", env.Attempt)
		}
		if env.MaxAttempts < 1 {
			return nil, fmt.Errorf("invalid envelope max_attempts: %d", env.MaxAttempts)
		}
	default:
		return nil, fmt.Errorf("unsupported envelope version: %d", env.V)
	}
	return env, nil
}
