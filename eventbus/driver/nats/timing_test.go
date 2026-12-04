package nats

import (
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func TestValidateTimingChecksAckWait(t *testing.T) {
	backend := &natsTransport{}
	plan := transport.TimingPlan{HeartbeatInterval: 10 * time.Second, SettleTimeout: 5 * time.Second}
	for _, tt := range []struct {
		name    string
		options map[string]any
		wantErr bool
	}{
		{"default ack wait", nil, false},
		{"ack wait 1m", map[string]any{"nats.ack_wait": time.Minute}, false},
		{"ack wait 5s", map[string]any{"nats.ack_wait": 5 * time.Second}, true},
		{"ack wait 100ms", map[string]any{"nats.ack_wait": 100 * time.Millisecond}, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			err := backend.ValidateTiming(transport.Topology{Options: tt.options}, plan)
			if (err != nil) != tt.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
