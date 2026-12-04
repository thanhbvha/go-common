package eventbus

import (
	"fmt"
	"math"
	"sort"
	"strings"
	"sync/atomic"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func (e *engine) DeclareTask(jobType string, opts ...TaskOption) error {
	release, err := e.beginDeclaration()
	if err != nil {
		return err
	}
	defer release()

	topo, err := e.buildTopology(TaskTopology, jobType, opts)
	if err != nil {
		return err
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if atomic.LoadInt32(&e.state) != stateNew {
		return lifecycleDeclarationError(atomic.LoadInt32(&e.state))
	}
	if _, exists := e.eventTopologies[jobType]; exists {
		return fmt.Errorf("%w: %q is already an event", ErrTopologyKindConflict, jobType)
	}
	if existing, exists := e.taskTopologies[jobType]; exists {
		if equalTopology(existing, topo) {
			return nil
		}
		return fmt.Errorf("%w: task %q", ErrConflictingDeclaration, jobType)
	}
	e.taskTopologies[jobType] = cloneTopology(topo)
	return nil
}

func (e *engine) HandleTask(jobType string, handler Handler) error {
	release, err := e.beginDeclaration()
	if err != nil {
		return err
	}
	defer release()

	if err := validateName("task name", jobType); err != nil {
		return err
	}
	if handler == nil {
		return ErrNilHandler
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if atomic.LoadInt32(&e.state) != stateNew {
		return lifecycleDeclarationError(atomic.LoadInt32(&e.state))
	}
	if _, exists := e.eventTopologies[jobType]; exists {
		return fmt.Errorf("%w: %q is already an event", ErrTopologyKindConflict, jobType)
	}
	if _, declared := e.taskTopologies[jobType]; !declared {
		return fmt.Errorf("%w: task %q", ErrUndeclaredTopology, jobType)
	}
	if _, exists := e.handlers[jobType]; exists {
		return fmt.Errorf("%w: task %q", ErrDuplicateHandler, jobType)
	}
	e.handlers[jobType] = handler
	return nil
}

func (e *engine) DeclareEvent(eventName string, opts ...EventOption) error {
	release, err := e.beginDeclaration()
	if err != nil {
		return err
	}
	defer release()

	topo, err := e.buildTopology(EventTopology, eventName, opts)
	if err != nil {
		return err
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if atomic.LoadInt32(&e.state) != stateNew {
		return lifecycleDeclarationError(atomic.LoadInt32(&e.state))
	}
	if _, exists := e.taskTopologies[eventName]; exists {
		return fmt.Errorf("%w: %q is already a task", ErrTopologyKindConflict, eventName)
	}
	if existing, exists := e.eventTopologies[eventName]; exists {
		if equalTopology(existing, topo) {
			return nil
		}
		return fmt.Errorf("%w: event %q", ErrConflictingDeclaration, eventName)
	}
	e.eventTopologies[eventName] = cloneTopology(topo)
	return nil
}

func (e *engine) Subscribe(eventName, handlerName string, handler Handler, opts ...SubscriberOption) error {
	release, err := e.beginDeclaration()
	if err != nil {
		return err
	}
	defer release()

	if err := validateName("event name", eventName); err != nil {
		return err
	}
	if err := validateName("subscriber name", handlerName); err != nil {
		return err
	}
	if handler == nil {
		return ErrNilHandler
	}

	e.mu.Lock()
	defer e.mu.Unlock()
	if atomic.LoadInt32(&e.state) != stateNew {
		return lifecycleDeclarationError(atomic.LoadInt32(&e.state))
	}
	if _, exists := e.taskTopologies[eventName]; exists {
		return fmt.Errorf("%w: %q is already a task", ErrTopologyKindConflict, eventName)
	}

	if _, exists := e.subscribers[eventName][handlerName]; exists {
		return fmt.Errorf("%w: event %q subscriber %q", ErrDuplicateSubscriber, eventName, handlerName)
	}
	topo, declared := e.eventTopologies[eventName]
	if !declared {
		// Compatibility path: Subscribe historically declared the event. New
		// code should call DeclareEvent explicitly before adding subscribers.
		topo = Topology{Namespace: e.cfg.Namespace, JobType: eventName, Kind: EventTopology}
	}
	materialized, err := applySubscriberOptions(topo, opts)
	if err != nil {
		return err
	}
	if err := validateTopology(materialized, e.transport); err != nil {
		return err
	}
	if !declared {
		e.eventTopologies[eventName] = cloneTopology(topo)
	}

	if e.subscribers[eventName] == nil {
		e.subscribers[eventName] = make(map[string]Handler)
		e.subTopologies[eventName] = make(map[string]Topology)
	}
	e.subscribers[eventName][handlerName] = handler
	e.subTopologies[eventName][handlerName] = materialized

	return nil
}

func (e *engine) buildTopology(kind TopologyKind, name string, opts []TopologyOption) (Topology, error) {
	topo := Topology{Namespace: e.cfg.Namespace, JobType: name, Kind: kind}
	if err := applyTopologyOptions(&topo, opts); err != nil {
		return Topology{}, err
	}
	if err := validateTopology(topo, e.transport); err != nil {
		return Topology{}, err
	}
	return topo, nil
}

// planFor resolves a topology's runtime timing and intake bounds: its own
// overrides first, then the Config defaults.
func (e *engine) planFor(topo Topology) transport.TimingPlan {
	limits := e.topologyLimits(topo)
	return transport.TimingPlan{
		ProcessTimeout:    limits.processTimeout,
		HeartbeatInterval: heartbeatIntervalFor(limits.processTimeout),
		SettleTimeout:     e.cfg.SettleTimeout,
		Concurrency:       limits.concurrency,
		Prefetch:          limits.prefetch,
	}
}

// timingFindings asks the driver whether each topology's options fit the
// runtime timing and returns every risky combination (code "timing"). Outside
// the production profile they are only logged: legitimate short leases exist
// in tests. e.mu must be held.
func (e *engine) timingFindings() []profileFinding {
	validator, ok := e.transport.(transport.TimingValidator)
	if !ok {
		return nil
	}
	var findings []profileFinding
	check := func(topo Topology, group string) {
		plan := e.planFor(topo)
		err := guardError(panicScopeProvisioning, "validate timing", nil, func() error { return validator.ValidateTiming(topo, plan) })
		if err != nil {
			subject := topo.Kind.String() + " " + topo.JobType
			if group != "" {
				subject += "/" + group
			}
			findings = append(findings, profileFinding{"timing", subject, err.Error()})
		}
	}
	for _, topo := range e.taskTopologies {
		check(topo, "")
	}
	for _, groups := range e.subTopologies {
		for group, topo := range groups {
			check(topo, group)
		}
	}
	sort.Slice(findings, func(i, j int) bool { return findings[i].subject < findings[j].subject })
	return findings
}

func (e *engine) validateCapacityPlan() error {
	topologies := len(e.taskTopologies) + len(e.eventTopologies)
	subscribers := 0
	for _, groups := range e.subscribers {
		subscribers += len(groups)
	}
	if e.cfg.MaxTopologies > 0 && topologies > e.cfg.MaxTopologies {
		return fmt.Errorf("%w: topology plan %d exceeds limit %d", ErrInvalidConfig, topologies, e.cfg.MaxTopologies)
	}
	if e.cfg.MaxSubscribers > 0 && subscribers > e.cfg.MaxSubscribers {
		return fmt.Errorf("%w: subscriber plan %d exceeds limit %d", ErrInvalidConfig, subscribers, e.cfg.MaxSubscribers)
	}
	return e.validateInflightBytes()
}

type inflightShare struct {
	name  string
	slots int
	limit int
	bytes int64
}

// validateInflightBytes sums (Concurrency + Prefetch) * MaxPayloadBytes over
// every consumer that has a handler, using each topology's resolved limits,
// and fails when the total exceeds Config.MaxInflightBytes. The message lists
// the largest consumers. e.mu must be held.
func (e *engine) validateInflightBytes() error {
	if e.cfg.MaxInflightBytes <= 0 {
		return nil
	}
	var shares []inflightShare
	add := func(name string, topo Topology) {
		l := e.topologyLimits(topo)
		slots := l.concurrency + l.prefetch
		shares = append(shares, inflightShare{name, slots, l.maxPayloadBytes, mulSat(int64(slots), int64(l.maxPayloadBytes))})
	}
	for jobType := range e.handlers {
		add("task "+jobType, e.taskTopologies[jobType])
	}
	for eventName, groups := range e.subscribers {
		for group := range groups {
			add("event "+eventName+"/"+group, e.subTopologies[eventName][group])
		}
	}
	var total int64
	for _, s := range shares {
		total = addSat(total, s.bytes)
	}
	if total <= e.cfg.MaxInflightBytes {
		return nil
	}
	sort.Slice(shares, func(i, j int) bool {
		if shares[i].bytes != shares[j].bytes {
			return shares[i].bytes > shares[j].bytes
		}
		return shares[i].name < shares[j].name
	})
	const shown = 5
	var detail []string
	for i, s := range shares {
		if i == shown {
			detail = append(detail, fmt.Sprintf("... %d more", len(shares)-shown))
			break
		}
		detail = append(detail, fmt.Sprintf("%s: %d slots x %d bytes = %d", s.name, s.slots, s.limit, s.bytes))
	}
	return fmt.Errorf("%w: inflight plan %d bytes exceeds MaxInflightBytes %d (%s)",
		ErrInvalidConfig, total, e.cfg.MaxInflightBytes, strings.Join(detail, "; "))
}

// mulSat and addSat saturate at MaxInt64 so absurd limits fail the plan check
// instead of wrapping around it.
func mulSat(a, b int64) int64 {
	if a != 0 && b > math.MaxInt64/a {
		return math.MaxInt64
	}
	return a * b
}

func addSat(a, b int64) int64 {
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}
