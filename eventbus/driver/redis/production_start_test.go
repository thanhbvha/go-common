package redis

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
)

type captureLogger struct {
	mu    sync.Mutex
	warns []string
	infos []string
}

func (l *captureLogger) record(dst *[]string, msg string, args []any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	var b strings.Builder
	b.WriteString(msg)
	for _, a := range args {
		b.WriteString(" ")
		b.WriteString(toString(a))
	}
	*dst = append(*dst, b.String())
}

func toString(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func (l *captureLogger) Debug(string, ...any)      {}
func (l *captureLogger) Info(m string, a ...any)   { l.record(&l.infos, m, a) }
func (l *captureLogger) Warn(m string, a ...any)   { l.record(&l.warns, m, a) }
func (l *captureLogger) Error(string, ...any)      {}
func (l *captureLogger) DebugAsync(string, ...any) {}
func (l *captureLogger) InfoAsync(m string, a ...any) {
	l.record(&l.infos, m, a)
}
func (l *captureLogger) WarnAsync(m string, a ...any) {
	l.record(&l.warns, m, a)
}
func (l *captureLogger) ErrorAsync(string, ...any) {}

func (l *captureLogger) all(dst *[]string) string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Join(*dst, "\n")
}

// nonNoopMetrics satisfies the profile's "real Metrics" rule: it only has to
// be something other than the built-in no-op.
type nonNoopMetrics struct{}

func (nonNoopMetrics) IncEnqueue(string, string)       {}
func (nonNoopMetrics) IncDequeue(string)               {}
func (nonNoopMetrics) IncComplete(string, string)      {}
func (nonNoopMetrics) ObserveDuration(string, float64) {}

func productionRedisBus(t *testing.T, logger eventbus.Logger, mutate func(*eventbus.Config), declare func(eventbus.Bus)) eventbus.Bus {
	t.Helper()
	backend, rc := delayedBackend(t)
	_ = rc
	cfg := eventbus.DefaultConfig()
	cfg.Profile = eventbus.ProfileProduction
	cfg.Namespace = "orders-prod"
	cfg.Logger = logger
	cfg.Metrics = nonNoopMetrics{}
	cfg.MaxTopologies, cfg.MaxSubscribers, cfg.MaxInflightBytes = 10, 10, 1<<30
	cfg.ShutdownTimeout = time.Minute
	cfg.SettleRetries = 2
	if mutate != nil {
		mutate(&cfg)
	}
	bus, err := eventbus.Open(cfg, eventbus.WithTransport(backend))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bus.Close(context.Background()) })
	declare(bus)
	return bus
}

func noop(context.Context, eventbus.Job) error { return nil }

func TestRealRedisDriverWarnsAboutBatchSizeThroughStart(t *testing.T) {
	bounded := []eventbus.TopologyOption{WithMaxReadyEntries(1000), WithMaxDLQEntries(100)}
	for name, tc := range map[string]struct {
		topology []eventbus.TopologyOption
		mutate   func(*eventbus.Config)
		want     bool
	}{
		"unset, Config defaults 10+20":     {bounded, nil, true},
		"set explicitly":                   {append(append([]eventbus.TopologyOption{}, bounded...), WithBatchSize(32)), nil, false},
		"small consumer 1+1":               {append(append([]eventbus.TopologyOption{}, bounded...), eventbus.WithConcurrency(1), eventbus.WithPrefetch(1)), nil, false},
		"small by Config, large by option": {append(append([]eventbus.TopologyOption{}, bounded...), eventbus.WithConcurrency(8)), func(c *eventbus.Config) { c.Concurrency, c.Prefetch = 1, 1 }, true},
	} {
		t.Run(name, func(t *testing.T) {
			logger := &captureLogger{}
			bus := productionRedisBus(t, logger, tc.mutate, func(b eventbus.Bus) {
				if err := b.DeclareTask("job", tc.topology...); err != nil {
					t.Fatal(err)
				}
				if err := b.HandleTask("job", noop); err != nil {
					t.Fatal(err)
				}
			})
			if err := bus.Start(context.Background()); err != nil {
				t.Fatalf("Start = %v: a batch size warning must never fail Start", err)
			}
			warned := strings.Contains(logger.all(&logger.warns), "production profile warning") && strings.Contains(logger.all(&logger.warns), "redis.batch_size")
			if warned != tc.want {
				t.Fatalf("warned = %v, want %v; warnings:\n%s", warned, tc.want, logger.all(&logger.warns))
			}
		})
	}
}

func TestRealRedisDriverBatchSizeWarningCanBeAccepted(t *testing.T) {
	logger := &captureLogger{}
	bus := productionRedisBus(t, logger, func(c *eventbus.Config) {
		c.ProfileExceptions = map[string]string{"redis.batch_size": "Redis runs on the same host, latency is under 100us"}
	}, func(b eventbus.Bus) {
		if err := b.DeclareTask("job", WithMaxReadyEntries(1000), WithMaxDLQEntries(100)); err != nil {
			t.Fatal(err)
		}
		if err := b.HandleTask("job", noop); err != nil {
			t.Fatal(err)
		}
	})
	if err := bus.Start(context.Background()); err != nil {
		t.Fatalf("Start = %v", err)
	}
	if strings.Contains(logger.all(&logger.warns), "redis.batch_size") {
		t.Fatalf("an accepted warning still warned:\n%s", logger.all(&logger.warns))
	}
	if !strings.Contains(logger.all(&logger.infos), "production profile warning accepted") || !strings.Contains(logger.all(&logger.infos), "latency is under 100us") {
		t.Fatalf("the acceptance and its reason were not logged:\n%s", logger.all(&logger.infos))
	}
}

// A producer-only service has no consumer, so a read-side rule must not fire.
func TestRealRedisDriverDoesNotWarnForProducerOnly(t *testing.T) {
	logger := &captureLogger{}
	bus := productionRedisBus(t, logger, nil, func(b eventbus.Bus) {
		if err := b.DeclareTask("job", WithMaxReadyEntries(1000), WithMaxDLQEntries(100)); err != nil {
			t.Fatal(err)
		}
	})
	if err := bus.Start(context.Background()); err != nil {
		t.Fatalf("Start = %v", err)
	}
	if strings.Contains(logger.all(&logger.warns), "redis.batch_size") {
		t.Fatalf("a producer-only topology was warned about reading:\n%s", logger.all(&logger.warns))
	}
}
