package eventbus

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

type profileMetrics struct{ noopMetrics }

func (profileMetrics) IncEnqueue(string, string) {}

// productionConfig satisfies every Config-level requirement.
func productionConfig() (Config, *levelLogger) {
	logger := &levelLogger{}
	cfg := DefaultConfig()
	cfg.Profile = ProfileProduction
	cfg.Namespace = "orders-prod"
	cfg.Logger = logger
	cfg.Metrics = profileMetrics{}
	cfg.MaxTopologies, cfg.MaxSubscribers, cfg.MaxInflightBytes = 10, 10, 1<<30
	cfg.ShutdownTimeout = time.Minute
	cfg.SettleRetries = 2
	return cfg, logger
}

func TestProductionProfileConfig(t *testing.T) {
	cfg, _ := productionConfig()
	if err := cfg.Validate(); err != nil {
		t.Fatalf("a compliant config was rejected: %v", err)
	}
}

func TestProductionProfileReportsEveryConfigViolationAtOnce(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Profile = ProfileProduction
	err := cfg.Validate()
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Validate = %v, want ErrInvalidConfig", err)
	}
	for _, code := range []string{"namespace_default", "logger_noop", "metrics_noop", "max_topologies",
		"max_subscribers", "max_inflight_bytes", "shutdown_timeout", "settle_retries"} {
		if !strings.Contains(err.Error(), "["+code+"]") {
			t.Errorf("error lacks %s: %v", code, err)
		}
	}
	if !strings.Contains(err.Error(), "8 violation(s)") {
		t.Errorf("want all 8 at once: %v", err)
	}
}

func TestProductionProfileEachConfigRule(t *testing.T) {
	for code, mutate := range map[string]func(*Config){
		"namespace_default":  func(c *Config) { c.Namespace = DefaultNamespace },
		"logger_noop":        func(c *Config) { c.Logger = nil },
		"metrics_noop":       func(c *Config) { c.Metrics = nil },
		"max_topologies":     func(c *Config) { c.MaxTopologies = 0 },
		"max_subscribers":    func(c *Config) { c.MaxSubscribers = 0 },
		"max_inflight_bytes": func(c *Config) { c.MaxInflightBytes = 0 },
		"shutdown_timeout":   func(c *Config) { c.ShutdownTimeout = 0 },
		"settle_retries":     func(c *Config) { c.SettleRetries = 0 },
	} {
		t.Run(code, func(t *testing.T) {
			cfg, _ := productionConfig()
			mutate(&cfg)
			err := cfg.Validate()
			if err == nil || !strings.Contains(err.Error(), "["+code+"]") || !strings.Contains(err.Error(), "1 violation(s)") {
				t.Fatalf("Validate = %v, want exactly [%s]", err, code)
			}
		})
	}
}

func TestProfileExceptionsAndValidation(t *testing.T) {
	cfg, logger := productionConfig()
	cfg.Metrics = nil
	cfg.ProfileExceptions = map[string]string{"metrics_noop": "metrics arrive next sprint"}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("excepted violation still failed: %v", err)
	}
	if got := logger.snapshot(); len(got) != 1 || got[0] != "warn:eventbus: production profile exception applied" {
		t.Fatalf("exception must be logged at Warn: %v", got)
	}

	for name, c := range map[string]Config{
		"unknown profile": {Profile: "staging"},
		"blank reason":    {ProfileExceptions: map[string]string{"x": "  "}},
		"blank code":      {ProfileExceptions: map[string]string{" ": "why"}},
	} {
		c := c
		if err := c.Validate(); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: Validate = %v, want ErrInvalidConfig", name, err)
		}
	}
	// Outside the production profile the same Config is fine.
	plain := DefaultConfig()
	if err := plain.Validate(); err != nil {
		t.Fatal(err)
	}
}

// productionTransport returns canned findings for every topology.
type productionTransport struct {
	lifecycleTransport
	findings []transport.ProductionFinding
	panics   bool
}

func (p *productionTransport) ValidateProduction(transport.Topology) []transport.ProductionFinding {
	if p.panics {
		panic("validator")
	}
	return p.findings
}

func productionBus(t *testing.T, mutate func(*Config), backend transport.Transport, declare func(Bus)) (Bus, *levelLogger) {
	t.Helper()
	cfg, logger := productionConfig()
	if mutate != nil {
		mutate(&cfg)
	}
	b, err := Open(cfg, WithTransport(backend))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close(context.Background()) })
	declare(b)
	return b, logger
}

func declareOneTask(b Bus) {
	if err := b.DeclareTask("job"); err != nil {
		panic(err)
	}
}

func TestProductionProfileStartAggregatesDriverFindings(t *testing.T) {
	backend := &productionTransport{findings: []transport.ProductionFinding{
		{Code: "x.one", Message: "first"},
		{Code: "x.two", Message: "second"},
		{Code: "x.warn", Message: "only a warning", Warning: true},
	}}
	b, logger := productionBus(t, nil, backend, declareOneTask)
	err := b.Start(context.Background())
	if !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Start = %v, want ErrInvalidConfig", err)
	}
	for _, want := range []string{"[x.one] task job", "[x.two] task job", "2 violation(s)"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error lacks %q: %v", want, err)
		}
	}
	if strings.Contains(err.Error(), "x.warn") {
		t.Errorf("a warning failed Start: %v", err)
	}
	if backend.provisions.Load() != 0 {
		t.Fatal("provisioned before the profile check failed")
	}
	warned := false
	for _, e := range logger.snapshot() {
		warned = warned || e == "warn:eventbus: production profile warning"
	}
	if !warned {
		t.Fatalf("warning finding was not logged: %v", logger.snapshot())
	}
	// The failed Start must not poison the bus: fixing the cause lets it start.
	backend.findings = nil
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("Start after fixing the findings = %v", err)
	}
}

func TestProductionProfileDriverFindingException(t *testing.T) {
	backend := &productionTransport{findings: []transport.ProductionFinding{{Code: "x.one", Message: "first"}}}
	b, logger := productionBus(t, func(c *Config) {
		c.ProfileExceptions = map[string]string{"x.one": "single-broker staging"}
	}, backend, declareOneTask)
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("Start = %v", err)
	}
	found := false
	for _, e := range logger.snapshot() {
		found = found || e == "warn:eventbus: production profile exception applied"
	}
	if !found {
		t.Fatalf("exception not logged at Warn: %v", logger.snapshot())
	}
}

func TestProductionProfileValidatorPanicIsAViolation(t *testing.T) {
	b, _ := productionBus(t, nil, &productionTransport{panics: true}, declareOneTask)
	err := b.Start(context.Background())
	if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), "[production_validator]") {
		t.Fatalf("Start = %v", err)
	}
}

func TestProductionProfileRejectsLegacyResourceNames(t *testing.T) {
	b, _ := productionBus(t, nil, &lifecycleTransport{}, func(b Bus) {
		if err := b.DeclareTask("old", WithLegacyResourceNames()); err != nil {
			t.Fatal(err)
		}
		if err := b.DeclareEvent("ok"); err != nil {
			t.Fatal(err)
		}
	})
	err := b.Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "[legacy_resource_names] task old") || strings.Contains(err.Error(), "event ok") {
		t.Fatalf("Start = %v", err)
	}
}

// A transport without ProductionValidator is not judged, and the profile is
// inert unless requested.
func TestProductionProfileOptionalAndOffByDefault(t *testing.T) {
	b, _ := productionBus(t, nil, &lifecycleTransport{}, declareOneTask)
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("Start = %v", err)
	}
	plain, err := Open(DefaultConfig(), WithTransport(&productionTransport{findings: []transport.ProductionFinding{{Code: "x", Message: "m"}}}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = plain.Close(context.Background()) })
	if err := plain.DeclareTask("job"); err != nil {
		t.Fatal(err)
	}
	if err := plain.Start(context.Background()); err != nil {
		t.Fatalf("driver findings must not apply without the profile: %v", err)
	}
}

// Under the profile a timing finding fails Start; without it, it only warns.
func TestProductionProfileTimingIsAViolation(t *testing.T) {
	backend := &timingTransport{plans: map[string]transport.TimingPlan{}, err: errors.New("lease too short")}
	b, _ := productionBus(t, nil, backend, declareOneTask)
	err := b.Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "[timing] task job") {
		t.Fatalf("Start = %v", err)
	}
}

// connectionTransport reports canned connection findings.
type connectionTransport struct {
	lifecycleTransport
	findings []transport.ProductionFinding
	calls    int
	panics   bool
}

func (c *connectionTransport) ValidateConnection() []transport.ProductionFinding {
	c.calls++
	if c.panics {
		panic("validator")
	}
	return c.findings
}

// The connection is shared, so it is checked once however many topologies exist.
func TestProductionProfileChecksConnectionOnce(t *testing.T) {
	backend := &connectionTransport{findings: []transport.ProductionFinding{
		{Code: "x.insecure_transport", Message: "plaintext"},
		{Code: "x.no_auth", Message: "no credentials", Warning: true},
	}}
	b, logger := productionBus(t, nil, backend, func(b Bus) {
		for _, name := range []string{"a", "b", "c"} {
			if err := b.DeclareTask(name); err != nil {
				t.Fatal(err)
			}
		}
	})
	err := b.Start(context.Background())
	if err == nil || !strings.Contains(err.Error(), "[x.insecure_transport] connection: plaintext") || !strings.Contains(err.Error(), "1 violation(s)") {
		t.Fatalf("Start = %v", err)
	}
	if strings.Contains(err.Error(), "x.no_auth") {
		t.Errorf("a warning failed Start: %v", err)
	}
	if backend.calls != 1 {
		t.Fatalf("ValidateConnection calls = %d, want 1", backend.calls)
	}
	warned := false
	for _, e := range logger.snapshot() {
		warned = warned || e == "warn:eventbus: production profile warning"
	}
	if !warned {
		t.Fatalf("connection warning not logged: %v", logger.snapshot())
	}
}

func TestProductionProfileConnectionExceptionAndPanic(t *testing.T) {
	backend := &connectionTransport{findings: []transport.ProductionFinding{{Code: "x.insecure_transport", Message: "plaintext"}}}
	b, _ := productionBus(t, func(c *Config) {
		c.ProfileExceptions = map[string]string{"x.insecure_transport": "private VLAN, TLS terminated by the mesh"}
	}, backend, declareOneTask)
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("excepted connection finding failed Start: %v", err)
	}

	b2, _ := productionBus(t, nil, &connectionTransport{panics: true}, declareOneTask)
	if err := b2.Start(context.Background()); err == nil || !strings.Contains(err.Error(), "[connection_validator]") {
		t.Fatalf("validator panic = %v", err)
	}
}

// Not under the profile: connection findings are never evaluated.
func TestConnectionNotCheckedWithoutProfile(t *testing.T) {
	backend := &connectionTransport{findings: []transport.ProductionFinding{{Code: "x.insecure_transport", Message: "plaintext"}}}
	b, err := Open(DefaultConfig(), WithTransport(backend))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close(context.Background()) })
	if err := b.DeclareTask("job"); err != nil {
		t.Fatal(err)
	}
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("Start = %v", err)
	}
	if backend.calls != 0 {
		t.Fatalf("ValidateConnection called %d times without the profile", backend.calls)
	}
}

// consumerValidator records every consumer the engine hands it.
type consumerValidator struct {
	lifecycleTransport
	mu       sync.Mutex
	seen     map[string]transport.TimingPlan
	calls    int
	findings func(transport.Topology) []transport.ProductionFinding
	panics   bool
}

func (c *consumerValidator) ValidateConsumerProduction(topo transport.Topology, plan transport.TimingPlan) []transport.ProductionFinding {
	if c.panics {
		panic("consumer validator")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.seen == nil {
		c.seen = map[string]transport.TimingPlan{}
	}
	c.seen[topo.Kind.String()+" "+topo.JobType] = plan
	c.calls++
	if c.findings == nil {
		return nil
	}
	return c.findings(topo)
}

func noopHandler(context.Context, Job) error { return nil }

// Only local consumers are checked, with the resolved plan: the Config
// defaults, then the topology's own overrides, then a subscriber's.
func TestProductionProfileChecksOnlyLocalConsumersWithTheResolvedPlan(t *testing.T) {
	backend := &consumerValidator{}
	b, _ := productionBus(t, func(c *Config) { c.Concurrency, c.Prefetch = 6, 7 }, backend, func(b Bus) {
		must := func(err error) {
			if err != nil {
				panic(err)
			}
		}
		must(b.DeclareTask("with-handler"))
		must(b.HandleTask("with-handler", noopHandler))
		must(b.DeclareTask("producer-only"))
		must(b.DeclareTask("overridden", WithConcurrency(3), WithPrefetch(4)))
		must(b.HandleTask("overridden", noopHandler))
		must(b.DeclareEvent("evt"))
		must(b.DeclareEvent("event-without-subscriber"))
		must(b.Subscribe("evt", "plain", noopHandler))
		must(b.Subscribe("evt", "tuned", noopHandler, WithConcurrency(1), WithPrefetch(2)))
	})
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("Start = %v", err)
	}
	backend.mu.Lock()
	defer backend.mu.Unlock()
	// Two subscribers share the event's name, so count calls, not map keys.
	if backend.calls != 4 {
		t.Fatalf("validator called %d times, want 4: the two tasks with handlers and the two subscribers (%v)", backend.calls, backend.seen)
	}
	for key, want := range map[string][2]int{
		"task with-handler": {6, 7}, "task overridden": {3, 4}, "event evt": {0, 0},
	} {
		if key == "event evt" {
			continue // the two subscribers share the topology name; checked below
		}
		got, ok := backend.seen[key]
		if !ok || got.Concurrency != want[0] || got.Prefetch != want[1] {
			t.Fatalf("%s: plan = %+v (seen %v), want concurrency/prefetch %v", key, got, ok, want)
		}
	}
	if _, ok := backend.seen["task producer-only"]; ok {
		t.Fatal("a producer-only task was passed to the consumer validator")
	}
	if _, ok := backend.seen["event event-without-subscriber"]; ok {
		t.Fatal("an event without subscribers was passed to the consumer validator")
	}
}

func TestProductionProfileConsumerSubscribersGetTheirOwnPlan(t *testing.T) {
	var mu sync.Mutex
	plans := map[string]transport.TimingPlan{}
	backend := &consumerPlanRecorder{record: func(topo transport.Topology, plan transport.TimingPlan) {
		mu.Lock()
		defer mu.Unlock()
		plans[topo.JobType+"|"+fmt.Sprint(topo.Options["eventbus.concurrency"])] = plan
	}}
	b, _ := productionBus(t, func(c *Config) { c.Concurrency, c.Prefetch = 6, 7 }, backend, func(b Bus) {
		if err := b.DeclareEvent("evt"); err != nil {
			panic(err)
		}
		if err := b.Subscribe("evt", "plain", noopHandler); err != nil {
			panic(err)
		}
		if err := b.Subscribe("evt", "tuned", noopHandler, WithConcurrency(1), WithPrefetch(2)); err != nil {
			panic(err)
		}
	})
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("Start = %v", err)
	}
	mu.Lock()
	defer mu.Unlock()
	if p := plans["evt|<nil>"]; p.Concurrency != 6 || p.Prefetch != 7 {
		t.Fatalf("plain subscriber plan = %+v, want Config defaults 6/7", p)
	}
	if p := plans["evt|1"]; p.Concurrency != 1 || p.Prefetch != 2 {
		t.Fatalf("tuned subscriber plan = %+v, want its override 1/2", p)
	}
}

type consumerPlanRecorder struct {
	lifecycleTransport
	record func(transport.Topology, transport.TimingPlan)
}

func (c *consumerPlanRecorder) ValidateConsumerProduction(topo transport.Topology, plan transport.TimingPlan) []transport.ProductionFinding {
	c.record(topo, plan)
	return nil
}

func TestProductionProfileConsumerWarningDoesNotFailStartAndIsLogged(t *testing.T) {
	backend := &consumerValidator{findings: func(transport.Topology) []transport.ProductionFinding {
		return []transport.ProductionFinding{{Code: "x.consumer_warn", Message: "advice", Warning: true}}
	}}
	b, logger := productionBus(t, nil, backend, func(b Bus) {
		if err := b.DeclareTask("job"); err != nil {
			panic(err)
		}
		if err := b.HandleTask("job", noopHandler); err != nil {
			panic(err)
		}
	})
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("a consumer warning failed Start: %v", err)
	}
	warned := false
	for _, e := range logger.snapshot() {
		warned = warned || e == "warn:eventbus: production profile warning"
	}
	if !warned {
		t.Fatalf("consumer warning not logged: %v", logger.snapshot())
	}
}

func TestProductionProfileConsumerViolationFailsStartAndNamesTheSubject(t *testing.T) {
	backend := &consumerValidator{findings: func(topo transport.Topology) []transport.ProductionFinding {
		return []transport.ProductionFinding{{Code: "x.consumer_bad", Message: "bad for " + topo.JobType}}
	}}
	b, _ := productionBus(t, nil, backend, func(b Bus) {
		for _, name := range []string{"b-job", "a-job"} {
			if err := b.DeclareTask(name); err != nil {
				panic(err)
			}
			if err := b.HandleTask(name, noopHandler); err != nil {
				panic(err)
			}
		}
	})
	err := b.Start(context.Background())
	if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), "[x.consumer_bad] task a-job") || !strings.Contains(err.Error(), "[x.consumer_bad] task b-job") || !strings.Contains(err.Error(), "2 violation(s)") {
		t.Fatalf("Start = %v", err)
	}
	if strings.Index(err.Error(), "task a-job") > strings.Index(err.Error(), "task b-job") {
		t.Fatalf("findings are not in a stable order: %v", err)
	}
}

func TestProductionProfileConsumerValidatorPanicIsAViolation(t *testing.T) {
	b, _ := productionBus(t, nil, &consumerValidator{panics: true}, func(b Bus) {
		if err := b.DeclareTask("job"); err != nil {
			panic(err)
		}
		if err := b.HandleTask("job", noopHandler); err != nil {
			panic(err)
		}
	})
	err := b.Start(context.Background())
	if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), "[consumer_production_validator] task job") {
		t.Fatalf("Start = %v", err)
	}
}

func TestProductionProfileConsumerValidatorInertOutsideTheProfile(t *testing.T) {
	backend := &consumerValidator{findings: func(transport.Topology) []transport.ProductionFinding {
		return []transport.ProductionFinding{{Code: "x.consumer_bad", Message: "m"}}
	}}
	plain, err := Open(DefaultConfig(), WithTransport(backend))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = plain.Close(context.Background()) })
	if err := plain.DeclareTask("job"); err != nil {
		t.Fatal(err)
	}
	if err := plain.HandleTask("job", noopHandler); err != nil {
		t.Fatal(err)
	}
	if err := plain.Start(context.Background()); err != nil {
		t.Fatalf("consumer findings applied without the profile: %v", err)
	}
	if len(backend.seen) != 0 {
		t.Fatalf("the consumer validator ran without the profile: %v", backend.seen)
	}
}

// A warning the operator accepted on purpose is logged once at Info with its
// reason and no longer warns on every Start.
func TestProductionProfileWarningCanBeAcceptedWithAnException(t *testing.T) {
	backend := &consumerValidator{findings: func(transport.Topology) []transport.ProductionFinding {
		return []transport.ProductionFinding{{Code: "x.consumer_warn", Message: "advice", Warning: true}}
	}}
	b, logger := productionBus(t, func(c *Config) {
		c.ProfileExceptions = map[string]string{"x.consumer_warn": "latency to the broker is under 100us"}
	}, backend, func(b Bus) {
		if err := b.DeclareTask("job"); err != nil {
			panic(err)
		}
		if err := b.HandleTask("job", noopHandler); err != nil {
			panic(err)
		}
	})
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("Start = %v", err)
	}
	var warned, accepted bool
	for _, e := range logger.snapshot() {
		warned = warned || e == "warn:eventbus: production profile warning"
		accepted = accepted || e == "info:eventbus: production profile warning accepted"
	}
	if warned || !accepted {
		t.Fatalf("warned=%v accepted=%v, want the warning replaced by one Info line: %v", warned, accepted, logger.snapshot())
	}
}
