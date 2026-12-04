package kafka

import (
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func TestValidateTimingFlagsProcessTimeoutAtRebalanceTimeout(t *testing.T) {
	backend := &kafkaTransport{}
	for _, tt := range []struct {
		timeout time.Duration
		wantErr bool
	}{
		{30 * time.Second, false},
		{groupRebalanceTimeout - time.Nanosecond, false},
		{groupRebalanceTimeout, true},
		{10 * time.Minute, true},
	} {
		err := backend.ValidateTiming(transport.Topology{}, transport.TimingPlan{ProcessTimeout: tt.timeout})
		if (err != nil) != tt.wantErr {
			t.Errorf("ProcessTimeout %v: err = %v, wantErr %v", tt.timeout, err, tt.wantErr)
		}
	}
}
