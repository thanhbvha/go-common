package transport

// ProductionFinding is one production-readiness problem in a topology's
// driver options. Code is namespaced by the driver ("kafka.replication_factor")
// and is the key an operator passes to Config.ProfileExceptions to accept it.
type ProductionFinding struct {
	Code    string
	Message string
	// Warning findings are logged and never fail Start.
	Warning bool
}

// ProductionValidator is implemented by transports that can judge a topology
// against the production profile. EventBus calls it from Start for every
// declared task and event when Config.Profile is "production" and reports all
// findings at once. Implementations must be pure: no network I/O.
type ProductionValidator interface {
	ValidateProduction(topology Topology) []ProductionFinding
}

// ConsumerProductionValidator is the consumer-side counterpart of
// ProductionValidator, for rules that depend on how a topology is consumed.
// EventBus calls it from Start under Config.Profile "production", once per
// local consumer: every task that has a handler and every subscriber (a
// producer-only topology is never passed). topology is the one the consumer
// runs with (a subscriber's overrides applied) and plan carries the resolved
// Concurrency and Prefetch, which usually come from Config rather than from
// the topology's options. Implementations must be pure: no network I/O.
type ConsumerProductionValidator interface {
	ValidateConsumerProduction(topology Topology, plan TimingPlan) []ProductionFinding
}
