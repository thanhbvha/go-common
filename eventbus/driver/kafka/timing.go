package kafka

import (
	"fmt"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

var _ transport.TimingValidator = (*kafkaTransport)(nil)

// groupRebalanceTimeout is franz-go's default group rebalance timeout
// (kgo/config.go). The driver does not override it. Kafka has no lease, so a
// handler that runs longer than this while BlockRebalanceOnPoll holds the
// rebalance gets the member removed from the group and its batch redelivered.
// This is the franz-go default; the driver does not expose the client value.
const groupRebalanceTimeout = 60 * time.Second

// ValidateTiming flags a ProcessTimeout that can outlast the group rebalance
// timeout.
func (t *kafkaTransport) ValidateTiming(_ transport.Topology, plan transport.TimingPlan) error {
	if plan.ProcessTimeout >= groupRebalanceTimeout {
		return fmt.Errorf("kafka: process timeout %s reaches the group rebalance timeout %s; Kafka has no lease, so a slow handler gets the consumer removed from the group and its records redelivered",
			plan.ProcessTimeout, groupRebalanceTimeout)
	}
	return nil
}
