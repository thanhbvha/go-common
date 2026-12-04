package eventbus

import (
	"errors"
	"math/rand/v2"
	"time"
)

// RetryPolicy defines how to calculate the backoff duration for the next attempt.
type RetryPolicy interface {
	// NextBackoff returns the duration to wait before the next attempt.
	// `attempt` is 1-indexed (1 means it's the first retry after initial failure).
	NextBackoff(attempt int) time.Duration
}

// A RetryPolicy may also implement `Validate() error`; Config.Validate calls it.

// ConstantBackoff retries with a fixed delay.
type ConstantBackoff struct {
	Delay time.Duration
}

func (c ConstantBackoff) NextBackoff(attempt int) time.Duration {
	return c.Delay
}

// Validate rejects a negative delay.
func (c ConstantBackoff) Validate() error {
	if c.Delay < 0 {
		return errors.New("constant backoff delay must not be negative")
	}
	return nil
}

// ExponentialBackoff retries with exponentially increasing delays.
type ExponentialBackoff struct {
	Initial time.Duration
	Max     time.Duration
	Factor  float64
	Jitter  bool
}

// DefaultExponentialBackoff returns a standard exponential backoff.
func DefaultExponentialBackoff() ExponentialBackoff {
	return ExponentialBackoff{
		Initial: 1 * time.Second,
		Max:     1 * time.Hour,
		Factor:  2.0,
		Jitter:  true,
	}
}

// Validate rejects a policy that would retry instantly, shrink, or never grow:
// Initial must be positive, Max at least Initial, and Factor at least 1
// (NaN fails the comparison).
func (e ExponentialBackoff) Validate() error {
	switch {
	case e.Initial <= 0:
		return errors.New("exponential backoff initial must be positive")
	case e.Max < e.Initial:
		return errors.New("exponential backoff max must not be less than initial")
	case !(e.Factor >= 1):
		return errors.New("exponential backoff factor must be at least 1")
	}
	return nil
}

func (e ExponentialBackoff) NextBackoff(attempt int) time.Duration {
	if attempt <= 0 {
		attempt = 1
	}

	delay := float64(e.Initial)
	for i := 1; i < attempt; i++ {
		delay *= e.Factor
	}

	if delay > float64(e.Max) {
		delay = float64(e.Max)
	}

	res := time.Duration(delay)
	if e.Jitter {
		// apply up to 20% jitter
		jitterMax := float64(res) * 0.2
		jitter := rand.Float64() * jitterMax
		res += time.Duration(jitter)
	}

	if res > e.Max {
		res = e.Max
	}

	return res
}
