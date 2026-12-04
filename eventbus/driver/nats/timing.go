package nats

import (
	"fmt"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

var _ transport.TimingValidator = (*natsTransport)(nil)

// ValidateTiming checks nats.ack_wait (default 5m) against the heartbeat
// cadence and settlement time.
func (t *natsTransport) ValidateTiming(topology transport.Topology, plan transport.TimingPlan) error {
	if err := transport.CheckLeaseTiming(topologyAckWait(topology), plan); err != nil {
		return fmt.Errorf("nats: %w", err)
	}
	return nil
}
