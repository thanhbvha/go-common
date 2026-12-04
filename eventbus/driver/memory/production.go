package memory

import "github.com/thanhbvha/go-common/v2/eventbus/transport"

var _ transport.ProductionValidator = (*memoryTransport)(nil)

// ValidateProduction always reports the driver: messages live in process
// memory and are lost on restart. Accept it for a deliberate single-process
// use with Config.ProfileExceptions["memory.not_durable"].
func (m *memoryTransport) ValidateProduction(transport.Topology) []transport.ProductionFinding {
	return []transport.ProductionFinding{{
		Code:    "memory.not_durable",
		Message: "the memory driver loses every queued message when the process stops",
	}}
}
