package health_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/health"
)

func TestSingleCheckCancellationAcrossProbeTypes(t *testing.T) {
	for _, scope := range []string{"readiness", "liveness", "health"} {
		t.Run(scope, func(t *testing.T) {
			checker := health.New().WithVersion("v1").WithErrorDetails(true)
			var called atomic.Bool
			check := func(context.Context) error { called.Store(true); return nil }
			probe := checker.CheckReadiness
			switch scope {
			case "liveness":
				checker.AddLivenessCheck("dependency", check)
				probe = checker.CheckLiveness
			case "health":
				checker.AddReadinessCheck("dependency", check)
				probe = checker.CheckHealth
			default:
				checker.AddReadinessCheck("dependency", check)
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			result := probe(ctx)
			if result.Status != health.StatusDown || result.Version != "v1" || len(result.Checks) != 1 || result.Checks["dependency"].Error != context.Canceled.Error() || called.Load() {
				t.Fatalf("canceled probe: %+v, callback called=%t", result, called.Load())
			}
			if result := probe(t.Context()); result.Status != health.StatusOK || !called.Load() {
				t.Fatalf("subsequent healthy probe: %+v", result)
			}
		})
	}
}

func TestHealthChecks(t *testing.T) {
	c := health.New().WithVersion("v1.0.0")

	c.AddReadinessCheck("db", health.CustomChecker(func(ctx context.Context) error {
		return nil
	}))

	c.AddReadinessCheck("redis", health.CustomChecker(func(ctx context.Context) error {
		return errors.New("redis down")
	}))

	c.AddLivenessCheck("memory", health.CustomChecker(func(ctx context.Context) error {
		return nil
	}))

	res := c.CheckHealth(context.Background())
	if res.Status != health.StatusDown {
		t.Errorf("expected health down due to redis, got %v", res.Status)
	}

	if res.Version != "v1.0.0" {
		t.Errorf("expected version v1.0.0, got %v", res.Version)
	}

	liveRes := c.CheckLiveness(context.Background())
	if liveRes.Status != health.StatusOK {
		t.Errorf("expected liveness ok, got %v", liveRes.Status)
	}
}

func TestHealthCheckTimeoutBoundsUncooperativeChecker(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	checker := health.New().WithTimeout(20 * time.Millisecond)
	checker.AddReadinessCheck("blocked", func(context.Context) error {
		<-release
		return nil
	})

	started := time.Now()
	result := checker.CheckReadiness(t.Context())
	if result.Status != health.StatusDown {
		t.Fatalf("expected timeout to mark readiness down, got %s", result.Status)
	}
	if elapsed := time.Since(started); elapsed > time.Second {
		t.Fatalf("health check was not bounded: %s", elapsed)
	}
}

func TestHealthCheckPanicIsSanitized(t *testing.T) {
	checker := health.New().WithErrorDetails(true)
	checker.AddReadinessCheck("panic", func(context.Context) error {
		panic("database-password")
	})

	result := checker.CheckReadiness(t.Context())
	check := result.Checks["panic"]
	if result.Status != health.StatusDown || check.Status != health.StatusDown {
		t.Fatalf("expected panic to mark readiness down: %+v", result)
	}
	if !strings.Contains(check.Error, health.ErrCheckPanic.Error()) {
		t.Fatalf("expected sanitized panic error, got %q", check.Error)
	}
	if strings.Contains(check.Error, "database-password") {
		t.Fatalf("panic value leaked through health response: %q", check.Error)
	}
}

func TestCheckerConfigurationIsConcurrentSafe(t *testing.T) {
	checker := health.New().AddReadinessCheck("ready", func(context.Context) error { return nil })
	var waitGroup sync.WaitGroup
	for index := range 50 {
		waitGroup.Add(2)
		go func() {
			defer waitGroup.Done()
			checker.WithVersion("v1").WithTimeout(time.Second).WithErrorDetails(index%2 == 0)
		}()
		go func() {
			defer waitGroup.Done()
			_ = checker.CheckReadiness(t.Context())
		}()
	}
	waitGroup.Wait()
}

func TestHealthChecksHideErrorDetailsByDefault(t *testing.T) {
	c := health.New().AddReadinessCheck("database", func(context.Context) error {
		return errors.New("postgres://user:secret@internal-db/service")
	})

	res := c.CheckReadiness(context.Background())
	if got := res.Checks["database"].Error; got != "" {
		t.Fatalf("expected dependency error to be hidden, got %q", got)
	}

	res = c.WithErrorDetails(true).CheckReadiness(context.Background())
	if got := res.Checks["database"].Error; got == "" {
		t.Fatal("expected dependency error when diagnostic details are enabled")
	}
}

func TestRepeatedProbesDoNotStartConcurrentBlockedChecks(t *testing.T) {
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	defer close(release)
	checker := health.New().WithTimeout(time.Millisecond).AddReadinessCheck("blocked", func(context.Context) error { entered <- struct{}{}; <-release; return nil })
	if checker.CheckReadiness(t.Context()).Status != health.StatusDown {
		t.Fatal("blocked check healthy")
	}
	<-entered
	for range 100 {
		if checker.CheckReadiness(t.Context()).Status != health.StatusDown {
			t.Fatal("busy check healthy")
		}
	}
	select {
	case <-entered:
		t.Fatal("checker executed concurrently")
	default:
	}
}

func TestConcurrentProbesShareOneHealthyExecution(t *testing.T) {
	var calls, inFlight, maxInFlight atomic.Int32
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	checker := health.New().AddReadinessCheck("slow", func(context.Context) error {
		calls.Add(1)
		n := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			m := maxInFlight.Load()
			if n <= m || maxInFlight.CompareAndSwap(m, n) {
				break
			}
		}
		once.Do(func() { close(entered) })
		<-release
		return nil
	})

	const probes = 20
	results := make(chan health.HealthResponse, probes)
	var wg sync.WaitGroup
	// The first probe starts the execution; the rest arrive while it runs.
	wg.Add(1)
	go func() { defer wg.Done(); results <- checker.CheckReadiness(t.Context()) }()
	<-entered
	for range probes - 1 {
		wg.Add(1)
		go func() { defer wg.Done(); results <- checker.CheckReadiness(t.Context()) }()
	}
	time.Sleep(50 * time.Millisecond) // let waiters attach to the in-flight execution
	close(release)
	wg.Wait()
	close(results)

	for r := range results {
		if r.Status != health.StatusOK {
			t.Fatalf("healthy dependency reported down for an overlapping probe: %+v", r)
		}
	}
	if got := maxInFlight.Load(); got != 1 {
		t.Fatalf("callback ran concurrently: max in flight = %d", got)
	}
}

func TestSharedExecutionSurvivesFirstCallerCancellation(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	checker := health.New().AddReadinessCheck("dep", func(ctx context.Context) error {
		close(entered)
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	})

	first, cancelFirst := context.WithCancel(t.Context())
	firstDone := make(chan health.HealthResponse, 1)
	go func() { firstDone <- checker.CheckReadiness(first) }()
	<-entered

	second := make(chan health.HealthResponse, 1)
	go func() { second <- checker.CheckReadiness(t.Context()) }()
	time.Sleep(50 * time.Millisecond)

	cancelFirst() // first client disconnects; the shared execution must keep running
	if r := <-firstDone; r.Status != health.StatusDown {
		t.Fatalf("canceled caller should be down: %+v", r)
	}
	close(release)
	if r := <-second; r.Status != health.StatusOK {
		t.Fatalf("second caller poisoned by first caller's cancellation: %+v", r)
	}
}

func TestWaiterReturnsWhenItsOwnContextEnds(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	entered := make(chan struct{})
	checker := health.New().WithTimeout(time.Minute).AddReadinessCheck("dep", func(context.Context) error {
		close(entered)
		<-release
		return nil
	})
	go checker.CheckReadiness(t.Context())
	<-entered

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	started := time.Now()
	r := checker.WithErrorDetails(true).CheckReadiness(ctx)
	if r.Status != health.StatusDown || r.Checks["dep"].Error != context.DeadlineExceeded.Error() {
		t.Fatalf("waiter result: %+v", r)
	}
	if time.Since(started) > time.Second {
		t.Fatal("waiter was not bounded by its own context")
	}
}

func TestExpiredExecutionReportsBusyUntilCallbackReturns(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	checker := health.New().WithTimeout(20*time.Millisecond).WithErrorDetails(true).
		AddReadinessCheck("stuck", func(context.Context) error {
			once.Do(func() { close(entered) })
			<-release
			return nil
		})

	checker.CheckReadiness(t.Context()) // times out, callback ignores ctx
	<-entered
	time.Sleep(30 * time.Millisecond) // the shared execution's own deadline has passed
	if r := checker.CheckReadiness(t.Context()); r.Checks["stuck"].Error != health.ErrCheckBusy.Error() {
		t.Fatalf("expected busy, got %+v", r)
	}
	close(release)
	deadline := time.Now().Add(time.Second)
	for checker.CheckReadiness(t.Context()).Status != health.StatusOK {
		if time.Now().After(deadline) {
			t.Fatal("check did not recover after callback returned")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestHTTPStatus(t *testing.T) {
	if got := (health.HealthResponse{Status: health.StatusOK}).HTTPStatus(); got != 200 {
		t.Fatalf("ok = %d", got)
	}
	if got := (health.HealthResponse{Status: health.StatusDown}).HTTPStatus(); got != 503 {
		t.Fatalf("down = %d", got)
	}
	if got := (health.HealthResponse{}).HTTPStatus(); got != 503 {
		t.Fatalf("zero value must fail closed, got %d", got)
	}
}
