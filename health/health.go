// Package health provides HTTP health check endpoints for microservices.
//
// It implements three standard Kubernetes-ready endpoints:
//   - /health — overall health (all checks combined)
//   - /ready  — readiness: service is ready to accept traffic
//   - /live   — liveness: service process is alive
//
// Basic usage:
//
//	h := health.New().
//	    WithVersion("v1.2.0").
//	    AddReadinessCheck("database", sqlchecker.New(db)).
//	    AddReadinessCheck("redis", redischecker.New(redisClient))
//
//	mux.Handle("/health", nethttp.Handler(h))
//	mux.Handle("/ready", nethttp.ReadyHandler(h))
//	mux.Handle("/live", nethttp.LiveHandler(h))
package health

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"time"
)

// ErrCheckPanic is reported internally when a health checker panics. The panic
// value and stack are intentionally not exposed through probe responses.
var ErrCheckPanic = errors.New("health: check panicked")
var ErrCheckBusy = errors.New("health: previous check still running")

// CheckFunc is a function that performs a single dependency health check.
// Return nil if healthy, non-nil error if unhealthy.
type CheckFunc func(ctx context.Context) error

// Status represents the health status of the service or a dependency.
type Status string

const (
	StatusOK   Status = "ok"
	StatusDown Status = "down"
)

// CheckResult is the result of a single named health check.
type CheckResult struct {
	Status     Status `json:"status"`
	Error      string `json:"error,omitempty"`
	DurationMs int64  `json:"duration_ms"`
}

// HealthResponse is the JSON body returned by health endpoints.
type HealthResponse struct {
	Status  Status                 `json:"status"`
	Checks  map[string]CheckResult `json:"checks,omitempty"`
	Version string                 `json:"version,omitempty"`
}

type checkEntry struct {
	name string
	fn   CheckFunc

	mu     sync.Mutex
	flight *flight // the single in-flight execution of fn, nil when idle
}

// flight is one execution of a callback shared by every probe that arrives
// while it runs. err is valid once done is closed.
type flight struct {
	ctx  context.Context
	done chan struct{}
	err  error
}

// HTTPStatus maps the overall status to the probe's HTTP status code:
// 200 when healthy, 503 otherwise.
func (r HealthResponse) HTTPStatus() int {
	if r.Status == StatusOK {
		return http.StatusOK
	}
	return http.StatusServiceUnavailable
}

// Checker manages a set of named health check functions.
// It is safe for concurrent use.
type Checker struct {
	mu              sync.RWMutex
	readinessChecks []*checkEntry
	livenessChecks  []*checkEntry
	version         string
	timeout         time.Duration
	includeErrors   bool
}

// New creates a new Checker with a default 5-second per-check timeout.
func New() *Checker {
	return &Checker{timeout: 5 * time.Second}
}

// WithVersion sets the service version included in every health response.
func (c *Checker) WithVersion(v string) *Checker {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.version = v
	return c
}

// WithTimeout sets the maximum duration for each individual check. Default: 5s.
func (c *Checker) WithTimeout(d time.Duration) *Checker {
	c.mu.Lock()
	defer c.mu.Unlock()
	if d <= 0 {
		panic("health: timeout must be positive")
	}
	c.timeout = d
	return c
}

// WithErrorDetails controls whether raw dependency errors are included in
// health responses. It is disabled by default because health endpoints are
// commonly exposed to load balancers and orchestrators.
func (c *Checker) WithErrorDetails(enabled bool) *Checker {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.includeErrors = enabled
	return c
}

// AddReadinessCheck registers a check for the /ready endpoint.
// Readiness checks typically verify external dependencies (DB, cache, upstream APIs).
func (c *Checker) AddReadinessCheck(name string, fn CheckFunc) *Checker {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.validateCheck(name, fn)
	c.readinessChecks = append(c.readinessChecks, &checkEntry{name: name, fn: fn})
	return c
}

// AddLivenessCheck registers a check for the /live endpoint.
// Liveness checks should be lightweight (e.g., memory usage, goroutine count).
func (c *Checker) AddLivenessCheck(name string, fn CheckFunc) *Checker {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.validateCheck(name, fn)
	c.livenessChecks = append(c.livenessChecks, &checkEntry{name: name, fn: fn})
	return c
}

// CheckReadiness runs all readiness checks concurrently.
func (c *Checker) CheckReadiness(ctx context.Context) HealthResponse {
	c.mu.RLock()
	checks := make([]*checkEntry, len(c.readinessChecks))
	copy(checks, c.readinessChecks)
	c.mu.RUnlock()
	return c.run(ctx, checks)
}

// CheckLiveness runs all liveness checks concurrently.
func (c *Checker) CheckLiveness(ctx context.Context) HealthResponse {
	c.mu.RLock()
	checks := make([]*checkEntry, len(c.livenessChecks))
	copy(checks, c.livenessChecks)
	c.mu.RUnlock()
	return c.run(ctx, checks)
}

// CheckHealth runs all checks (readiness + liveness) concurrently.
func (c *Checker) CheckHealth(ctx context.Context) HealthResponse {
	c.mu.RLock()
	all := append(append([]*checkEntry{}, c.readinessChecks...), c.livenessChecks...)
	c.mu.RUnlock()
	return c.run(ctx, all)
}

func (c *Checker) run(ctx context.Context, checks []*checkEntry) HealthResponse {
	c.mu.RLock()
	timeout := c.timeout
	includeErrors := c.includeErrors
	version := c.version
	c.mu.RUnlock()
	if len(checks) == 0 {
		return HealthResponse{Status: StatusOK, Version: version}
	}
	if len(checks) == 1 {
		// executeCheck already isolates the callback in a bounded goroutine.
		// A single dependency needs no additional coordinator goroutine/channel.
		entry := checks[0]
		r := runOne(ctx, entry, timeout, includeErrors)
		return HealthResponse{Status: r.Status, Checks: map[string]CheckResult{entry.name: r}, Version: version}
	}

	type result struct {
		name string
		res  CheckResult
	}
	ch := make(chan result, len(checks))

	for _, e := range checks {
		go func(entry *checkEntry) {
			ch <- result{name: entry.name, res: runOne(ctx, entry, timeout, includeErrors)}
		}(e)
	}

	results := make(map[string]CheckResult, len(checks))
	overall := StatusOK
	for range checks {
		r := <-ch
		results[r.name] = r.res
		if r.res.Status == StatusDown {
			overall = StatusDown
		}
	}

	return HealthResponse{Status: overall, Checks: results, Version: version}
}

func (c *Checker) validateCheck(name string, fn CheckFunc) {
	if strings.TrimSpace(name) == "" || fn == nil {
		panic("health: nonempty check name and callback required")
	}
	for _, e := range append(append([]*checkEntry{}, c.readinessChecks...), c.livenessChecks...) {
		if e.name == name {
			panic("health: duplicate check name " + name)
		}
	}
}

// runOne executes one check under its own timeout and converts the outcome
// to a CheckResult.
func runOne(ctx context.Context, entry *checkEntry, timeout time.Duration, includeErrors bool) CheckResult {
	checkCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	start := time.Now()
	err := executeCheck(checkCtx, entry, timeout)
	r := CheckResult{Status: StatusOK, DurationMs: time.Since(start).Milliseconds()}
	if err != nil {
		r.Status = StatusDown
		if includeErrors {
			r.Error = err.Error()
		}
	}
	return r
}

// executeCheck keeps at most one execution of entry.fn in flight. A probe that
// arrives while a healthy execution is running waits for its result (bounded
// by ctx) instead of failing. If that execution already exceeded its timeout,
// the callback ignores cancellation, so the probe reports ErrCheckBusy at once.
func executeCheck(ctx context.Context, entry *checkEntry, timeout time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	entry.mu.Lock()
	f := entry.flight
	switch {
	case f == nil:
		// The execution is shared, so it must not die with the first caller's
		// request context; it is bounded by the check timeout instead.
		runCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
		f = &flight{ctx: runCtx, done: make(chan struct{})}
		entry.flight = f
		go func() {
			var err error
			defer func() {
				if recover() != nil {
					err = ErrCheckPanic
				}
				entry.mu.Lock()
				entry.flight = nil
				entry.mu.Unlock()
				cancel()
				f.err = err
				close(f.done)
			}()
			err = entry.fn(runCtx)
		}()
	case f.ctx.Err() != nil:
		entry.mu.Unlock()
		return ErrCheckBusy
	}
	entry.mu.Unlock()

	select {
	case <-f.done:
		return f.err
	case <-ctx.Done():
		return ctx.Err()
	}
}
