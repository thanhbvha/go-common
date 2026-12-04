package kafka

import "github.com/thanhbvha/go-common/v2/eventbus/transport"

var _ transport.ProductionValidator = (*kafkaTransport)(nil)

// ValidateProduction requires explicit durability settings. The driver
// creates topics with one partition and replication factor 1 when unset,
// which loses data on a single broker failure.
func (t *kafkaTransport) ValidateProduction(topo transport.Topology) []transport.ProductionFinding {
	var out []transport.ProductionFinding
	if rf, _ := topo.Options["kafka.replication_factor"].(int16); rf < 3 {
		out = append(out, transport.ProductionFinding{
			Code:    "kafka.replication_factor",
			Message: "WithReplicationFactor must be at least 3 (the default is 1: one broker failure loses data)",
		})
	}
	if _, ok := topo.Options["kafka.partitions"].(int32); !ok {
		out = append(out, transport.ProductionFinding{
			Code:    "kafka.partitions",
			Message: "WithPartitions must be set explicitly (the default is 1, which caps consumer parallelism and cannot be reduced later)",
		})
	}
	configs, _ := topo.Options["kafka.topic_configs"].(map[string]string)
	if _, ok := configs["min.insync.replicas"]; !ok {
		out = append(out, transport.ProductionFinding{
			Code:    "kafka.min_insync_replicas",
			Message: `WithTopicConfigs lacks "min.insync.replicas"; without it acks=all still succeeds with one replica`,
			Warning: true,
		})
	}
	return out
}
