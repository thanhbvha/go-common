package redis

import "github.com/thanhbvha/go-common/v2/eventbus/transport"

var (
	_ transport.ProductionValidator         = (*redisTransport)(nil)
	_ transport.ConsumerProductionValidator = (*redisTransport)(nil)
)

// batchSizeWarnThreshold is the smallest intake capacity (Concurrency +
// Prefetch) at which an unset redis.batch_size is worth a warning. The reader
// fetches min(batch_size, capacity) per XREADGROUP, so below this there is
// little to gain. Measured on Redis 8.12: with ~2.4 ms to the server, capacity
// 30 went from 195 to 368 msg/s at batch 32 and capacity 4 from 194 to 275.
const batchSizeWarnThreshold = 4

// ValidateProduction requires explicit stream bounds. The defaults (1M ready,
// 50k dead-letter entries) are silent; a production operator should choose
// them. Persistence (appendonly yes) and the loss of acknowledged messages on
// asynchronous failover are server settings this check cannot see: see the
// Redis section of eventbus/reference/README.md.
func (t *redisTransport) ValidateProduction(topo transport.Topology) []transport.ProductionFinding {
	var out []transport.ProductionFinding
	if _, ok := topo.Options["redis.max_ready_entries"]; !ok {
		out = append(out, transport.ProductionFinding{
			Code:    "redis.max_ready_entries",
			Message: "WithMaxReadyEntries must be set explicitly",
		})
	}
	if _, ok := topo.Options["redis.max_dlq_entries"]; !ok {
		out = append(out, transport.ProductionFinding{
			Code:    "redis.max_dlq_entries",
			Message: "WithMaxDLQEntries must be set explicitly",
		})
	}
	return out
}

// ValidateConsumerProduction warns when a consumer reads one message per
// round trip. redis.batch_size defaults to 1; that costs nothing on a loopback
// connection but, with a real network between the application and Redis,
// throughput is bounded by round trips rather than by the handlers. It is a
// warning only: changing the batch changes how many messages one consumer
// holds in flight, so it is a decision, not a defect. A topology that sets
// WithBatchSize (even to 1) has decided and is not flagged.
func (t *redisTransport) ValidateConsumerProduction(topo transport.Topology, plan transport.TimingPlan) []transport.ProductionFinding {
	if _, set := topo.Options["redis.batch_size"]; set {
		return nil
	}
	if plan.Concurrency+plan.Prefetch < batchSizeWarnThreshold {
		return nil
	}
	return []transport.ProductionFinding{{
		Code: "redis.batch_size",
		Message: "WithBatchSize is unset, so the consumer reads one message per round trip; " +
			"with network latency to Redis this can cut throughput by roughly a half (try 32; the batch is capped at Concurrency+Prefetch). " +
			"Set it explicitly, or accept the default with ProfileExceptions",
		Warning: true,
	}}
}
