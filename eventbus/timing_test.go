package eventbus

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func TestRetryPolicyValidate(t *testing.T) {
	good := DefaultExponentialBackoff()
	tests := []struct {
		name    string
		policy  RetryPolicy
		wantErr bool
	}{
		{"default exponential", good, false},
		{"constant zero", ConstantBackoff{}, false},
		{"constant negative", ConstantBackoff{Delay: -1}, true},
		{"zero value exponential", ExponentialBackoff{}, true},
		{"zero initial", ExponentialBackoff{Max: time.Second, Factor: 2}, true},
		{"max below initial", ExponentialBackoff{Initial: time.Minute, Max: time.Second, Factor: 2}, true},
		{"factor below one", ExponentialBackoff{Initial: time.Second, Max: time.Minute, Factor: 0.5}, true},
		{"factor NaN", ExponentialBackoff{Initial: time.Second, Max: time.Minute, Factor: math.NaN()}, true},
		{"factor exactly one", ExponentialBackoff{Initial: time.Second, Max: time.Minute, Factor: 1}, false},
		{"max equals initial", ExponentialBackoff{Initial: time.Second, Max: time.Second, Factor: 2}, false},
		{"custom without Validate", fixedRetryPolicy(0), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := DefaultConfig()
			cfg.RetryPolicy = tt.policy
			err := cfg.Validate()
			if tt.wantErr != errors.Is(err, ErrInvalidConfig) {
				t.Fatalf("Validate() = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}

type panickingValidatePolicy struct{ ConstantBackoff }

func (panickingValidatePolicy) Validate() error { panic("validate") }

func TestRetryPolicyValidatePanicIsAnError(t *testing.T) {
	cfg := DefaultConfig()
	cfg.RetryPolicy = panickingValidatePolicy{}
	if err := cfg.Validate(); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Validate() = %v, want ErrInvalidConfig", err)
	}
}

type timingTransport struct {
	benchmarkTransport
	plans map[string]transport.TimingPlan
	err   error
}

func (b *timingTransport) ValidateTiming(topo transport.Topology, plan transport.TimingPlan) error {
	b.plans[topo.JobType] = plan
	return b.err
}

// Start must pass each topology its resolved timing (config default, then
// per-topology override) and only warn on a finding.
func TestStartValidatesTimingAndOnlyWarns(t *testing.T) {
	logger := &levelLogger{}
	backend := &timingTransport{plans: map[string]transport.TimingPlan{}, err: errors.New("lease too short")}
	cfg := DefaultConfig()
	cfg.Logger = logger
	cfg.SettleTimeout = 2 * time.Second
	b, err := Open(cfg, WithTransport(backend))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close(context.Background()) })
	if err := b.DeclareTask("plain"); err != nil {
		t.Fatal(err)
	}
	if err := b.DeclareTask("custom", WithProcessTimeout(90*time.Second), WithConcurrency(3), WithPrefetch(4)); err != nil {
		t.Fatal(err)
	}
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("Start must not fail on a timing finding: %v", err)
	}

	plain := backend.plans["plain"]
	if plain.ProcessTimeout != 30*time.Second || plain.HeartbeatInterval != 10*time.Second || plain.SettleTimeout != 2*time.Second {
		t.Fatalf("plain plan = %+v", plain)
	}
	custom := backend.plans["custom"]
	if custom.ProcessTimeout != 90*time.Second || custom.HeartbeatInterval != 30*time.Second || custom.Concurrency != 3 || custom.Prefetch != 4 {
		t.Fatalf("custom plan = %+v", custom)
	}
	warns := 0
	for _, entry := range logger.snapshot() {
		if strings.HasPrefix(entry, "warn:") && strings.Contains(entry, "risky timing") {
			warns++
		}
	}
	if warns != 2 {
		t.Fatalf("timing warnings = %d, want 2 (%v)", warns, logger.snapshot())
	}
}

func TestHeartbeatIntervalFor(t *testing.T) {
	for in, want := range map[time.Duration]time.Duration{
		0: time.Second, 2 * time.Second: time.Second, 30 * time.Second: 10 * time.Second, 5 * time.Minute: 100 * time.Second,
	} {
		if got := heartbeatIntervalFor(in); got != want {
			t.Errorf("heartbeatIntervalFor(%v) = %v, want %v", in, got, want)
		}
	}
}
