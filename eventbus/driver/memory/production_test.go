package memory

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

type prodLogger struct{}

func (prodLogger) Debug(string, ...any)      {}
func (prodLogger) Info(string, ...any)       {}
func (prodLogger) Warn(string, ...any)       {}
func (prodLogger) Error(string, ...any)      {}
func (prodLogger) DebugAsync(string, ...any) {}
func (prodLogger) InfoAsync(string, ...any)  {}
func (prodLogger) WarnAsync(string, ...any)  {}
func (prodLogger) ErrorAsync(string, ...any) {}

type prodMetrics struct{ eventbus.Metrics }

func productionConfig() eventbus.Config {
	cfg := eventbus.DefaultConfig()
	cfg.Profile = eventbus.ProfileProduction
	cfg.Namespace = "svc-prod"
	cfg.Logger = prodLogger{}
	cfg.Metrics = prodMetrics{cfg.Metrics}
	cfg.MaxTopologies, cfg.MaxSubscribers, cfg.MaxInflightBytes = 5, 5, 1<<30
	cfg.ShutdownTimeout = time.Minute
	cfg.SettleRetries = 1
	return cfg
}

func TestProductionProfileRejectsMemoryUnlessExcepted(t *testing.T) {
	if got := New().(transport.ProductionValidator).ValidateProduction(transport.Topology{}); len(got) != 1 || got[0].Code != "memory.not_durable" || got[0].Warning {
		t.Fatalf("findings = %v", got)
	}
	for _, tt := range []struct {
		name       string
		exceptions map[string]string
		wantErr    bool
	}{
		{"rejected", nil, true},
		{"excepted", map[string]string{"memory.not_durable": "single-process tool"}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := productionConfig()
			cfg.ProfileExceptions = tt.exceptions
			b, err := eventbus.Open(cfg, eventbus.WithTransport(New()))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = b.Close(context.Background()) })
			if err := b.DeclareTask("job"); err != nil {
				t.Fatal(err)
			}
			err = b.Start(context.Background())
			if tt.wantErr {
				if !errors.Is(err, eventbus.ErrInvalidConfig) || !strings.Contains(err.Error(), "[memory.not_durable] task job") {
					t.Fatalf("Start = %v", err)
				}
			} else if err != nil {
				t.Fatalf("Start = %v", err)
			}
		})
	}
}
