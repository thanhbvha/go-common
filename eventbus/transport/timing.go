package transport

import (
	"fmt"
	"time"
)

// TimingPlan is the runtime timing of one topology as resolved by EventBus.
type TimingPlan struct {
	// ProcessTimeout bounds one handler execution.
	ProcessTimeout time.Duration
	// HeartbeatInterval is the cadence EventBus wants before a driver lowers
	// it to fit its lease (see LeaseDelivery).
	HeartbeatInterval time.Duration
	// SettleTimeout bounds one settlement attempt.
	SettleTimeout time.Duration
	Concurrency   int
	Prefetch      int
}

// TimingValidator is implemented by transports that can check a topology's
// driver options against the runtime timing. EventBus calls it from Start.
// A non-nil error describes a risky combination, not a malformed option.
type TimingValidator interface {
	ValidateTiming(topology Topology, plan TimingPlan) error
}

// CheckLeaseTiming reports a lease (ack_wait style) too short for the
// heartbeat cadence plus one settlement: the last heartbeat precedes the
// handler's return, so the lease must outlive both or the broker redelivers a
// message that is about to be settled.
func CheckLeaseTiming(ackWait time.Duration, plan TimingPlan) error {
	heartbeat := plan.HeartbeatInterval
	if lease := ackWait / 3; lease > 0 && lease < heartbeat {
		heartbeat = lease
	}
	if ackWait <= heartbeat+plan.SettleTimeout {
		return fmt.Errorf("ack wait %s must exceed heartbeat interval %s plus settle timeout %s, otherwise the lease can expire during settlement and the message is redelivered",
			ackWait, heartbeat, plan.SettleTimeout)
	}
	return nil
}
