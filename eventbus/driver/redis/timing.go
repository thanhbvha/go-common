package redis

import (
	"fmt"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

var _ transport.TimingValidator = (*redisTransport)(nil)

// ValidateTiming checks redis.ack_wait (default 5m, see HeartbeatInterval)
// against the heartbeat cadence and settlement time.
func (t *redisTransport) ValidateTiming(topology transport.Topology, plan transport.TimingPlan) error {
	ackWait := 5 * time.Minute
	if v, ok := topology.Options["redis.ack_wait"].(time.Duration); ok {
		ackWait = v
	}
	if err := transport.CheckLeaseTiming(ackWait, plan); err != nil {
		return fmt.Errorf("redis: %w", err)
	}
	return nil
}
