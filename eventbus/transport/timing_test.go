package transport

import (
	"testing"
	"time"
)

func TestCheckLeaseTiming(t *testing.T) {
	plan := TimingPlan{HeartbeatInterval: 10 * time.Second, SettleTimeout: 5 * time.Second}
	tests := []struct {
		name    string
		ackWait time.Duration
		wantErr bool
	}{
		{"five minutes", 5 * time.Minute, false},
		// heartbeat is lowered to ackWait/3, so the boundary is ackWait*2/3 > 5s settle.
		{"just above boundary", 7500*time.Millisecond + 3*time.Nanosecond, false},
		{"at boundary", 7500 * time.Millisecond, true},
		{"shorter than settle", 3 * time.Second, true},
		{"millisecond", time.Millisecond, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := CheckLeaseTiming(tt.ackWait, plan)
			if (err != nil) != tt.wantErr {
				t.Fatalf("CheckLeaseTiming(%v) = %v, wantErr %v", tt.ackWait, err, tt.wantErr)
			}
		})
	}
}
