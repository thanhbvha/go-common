package ratelimit

import (
	"context"
	"errors"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// Rate-limit response headers set by every HTTP adapter.
const (
	HeaderLimit      = "X-RateLimit-Limit"
	HeaderRemaining  = "X-RateLimit-Remaining"
	HeaderReset      = "X-RateLimit-Reset"
	HeaderRetryAfter = "Retry-After"
)

// anonymousKey is the shared bucket for requests whose key cannot be resolved.
// Throttling them together is safer than letting them bypass the limiter.
const anonymousKey = "anonymous"

// Decision is the framework-independent outcome of one rate-limit check.
type Decision struct {
	// Proceed reports whether the next handler should run.
	Proceed bool
	// Status and Message describe the rejection when Proceed is false.
	Status  int
	Message string

	limit, remaining, reset, retryAfter string
}

// SetHeaders writes the rate-limit headers, if any, through set.
func (d Decision) SetHeaders(set func(key, value string)) {
	if d.limit == "" {
		return
	}
	set(HeaderLimit, d.limit)
	set(HeaderRemaining, d.remaining)
	set(HeaderReset, d.reset)
	if d.retryAfter != "" {
		set(HeaderRetryAfter, d.retryAfter)
	}
}

// Check runs the limiter for key and applies the failure policy. An empty key
// is limited under a shared bucket instead of being treated as a backend failure.
func (c MiddlewareConfig) Check(ctx context.Context, limiter Limiter, key string) Decision {
	if strings.TrimSpace(key) == "" {
		key = anonymousKey
	}
	result, err := limiter.Allow(ctx, key, c.Policy)
	if err == nil && result == nil {
		err = errors.New("ratelimit: backend returned no result")
	}
	if err != nil {
		if c.BackendFailure(ctx, err) {
			return Decision{Proceed: true}
		}
		return Decision{Status: http.StatusServiceUnavailable, Message: "Rate limit service unavailable"}
	}
	d := Decision{
		Proceed:   result.Allowed,
		limit:     strconv.Itoa(c.Policy.Limit),
		remaining: strconv.Itoa(max(0, result.Remaining)),
		reset:     strconv.FormatInt(time.Now().Add(result.ResetAfter).Unix(), 10),
	}
	if !result.Allowed {
		d.Status, d.Message = http.StatusTooManyRequests, "Too many requests"
		d.retryAfter = strconv.Itoa(RetryAfterSeconds(result.ResetAfter))
	}
	return d
}

// isNil reports whether v is nil or a typed nil pointer.
func isNil(v any) bool {
	if v == nil {
		return true
	}
	rv := reflect.ValueOf(v)
	return rv.Kind() == reflect.Ptr && rv.IsNil()
}
