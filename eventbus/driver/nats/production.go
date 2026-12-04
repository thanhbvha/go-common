package nats

import (
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

var _ transport.ProductionValidator = (*natsTransport)(nil)

// ValidateProduction requires a replicated stream with bounded age. The driver
// creates single-replica streams with no age limit when unset.
func (t *natsTransport) ValidateProduction(topo transport.Topology) []transport.ProductionFinding {
	var out []transport.ProductionFinding
	// Three replicas need a JetStream cluster; a single-server deployment accepts
	// this finding through Config.ProfileExceptions.
	if replicas, _ := topo.Options["nats.replicas"].(int); replicas < 3 {
		out = append(out, transport.ProductionFinding{
			Code:    "nats.replicas",
			Message: "WithReplicas must be at least 3 (the default is 1: one server failure loses data)",
		})
	}
	if age, _ := topo.Options["nats.maxage"].(time.Duration); age <= 0 {
		out = append(out, transport.ProductionFinding{
			Code:    "nats.maxage",
			Message: "WithMaxAge must be set (the default keeps messages forever and the stream grows without bound)",
		})
	}
	return out
}
