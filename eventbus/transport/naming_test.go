package transport

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// Expected broker names were computed independently of the implementation:
// uvarint(len(components)) then uvarint(len)+bytes for each component, encoded
// as unpadded RFC 4648 base32. A change to these strings breaks every deployed
// stream, topic and consumer group, so they are pinned on purpose.
const (
	wantTaskTuple    = "AMEGK5TFNZ2GE5LTAR2GC43LAZXXEZDFOJZQ"  // ("eventbus","task","orders")
	wantEventTuple   = "AMEGK5TFNZ2GE5LTAVSXMZLOOQDG64TEMVZHG" // ("eventbus","event","orders")
	wantGroupTuple   = "AEAWO"                                 // ("g")
	wantEmptyGroup   = "AEAA"                                  // ("")
	wantDotNSTuple   = "AMBWCLTCAR2GC43LAFRQ"                  // ("a.b","task","c")
	wantDotNameTuple = "AMAWCBDUMFZWWA3CFZRQ"                  // ("a","task","b.c")
)

func TestTopologyNameIsPinned(t *testing.T) {
	task := Topology{Namespace: "eventbus", JobType: "orders", Kind: TaskTopology}
	event := Topology{Namespace: "eventbus", JobType: "orders", Kind: EventTopology}

	if got, want := task.Name(), "eb2."+wantTaskTuple; got != want {
		t.Fatalf("task name = %q, want %q", got, want)
	}
	if got, want := event.Name(), "eb2."+wantEventTuple; got != want {
		t.Fatalf("event name = %q, want %q", got, want)
	}
	if got, want := task.NameWithSeparator("_"), "eb2_"+wantTaskTuple; got != want {
		t.Fatalf("separator name = %q, want %q", got, want)
	}
	if task.Name() == event.Name() {
		t.Fatal("a task and an event with the same name must not share a broker name")
	}
}

func TestTopologyNameIsInjectiveForSeparatorsInComponents(t *testing.T) {
	// ("a.b","c") and ("a","b.c") join to the same string with a separator;
	// the length-prefixed tuple must keep them apart.
	left := Topology{Namespace: "a.b", JobType: "c", Kind: TaskTopology}
	right := Topology{Namespace: "a", JobType: "b.c", Kind: TaskTopology}
	if left.Name() == right.Name() {
		t.Fatalf("aliased names %q", left.Name())
	}
	if got, want := left.Name(), "eb2."+wantDotNSTuple; got != want {
		t.Fatalf("left = %q, want %q", got, want)
	}
	if got, want := right.Name(), "eb2."+wantDotNameTuple; got != want {
		t.Fatalf("right = %q, want %q", got, want)
	}
	if strings.ContainsAny(left.Name()[len("eb2."):], ".-_ ") {
		t.Fatalf("encoded tuple must be a single safe component: %q", left.Name())
	}
}

func TestConsumerNameIsPinnedAndSeparatesGroups(t *testing.T) {
	topo := Topology{Namespace: "eventbus", JobType: "orders", Kind: EventTopology}

	if got, want := topo.ConsumerName("g"), "eb2."+wantEventTuple+".c."+wantGroupTuple; got != want {
		t.Fatalf("consumer = %q, want %q", got, want)
	}
	if got, want := topo.ConsumerNameWithSeparator("g", "-"), "eb2-"+wantEventTuple+"-c-"+wantGroupTuple; got != want {
		t.Fatalf("consumer with separator = %q, want %q", got, want)
	}
	if got, want := topo.ConsumerName(""), "eb2."+wantEventTuple+".c."+wantEmptyGroup; got != want {
		t.Fatalf("default group consumer = %q, want %q", got, want)
	}
	if topo.ConsumerName("a") == topo.ConsumerName("b") {
		t.Fatal("different groups must not share a consumer name")
	}
	if topo.ConsumerName("g") == topo.Name() {
		t.Fatal("consumer name must differ from the topology name")
	}
}

func TestLegacyNamesAreOptInAndKeepOldLayout(t *testing.T) {
	legacy := func(namespace string, kind TopologyKind) Topology {
		return Topology{
			Namespace: namespace, JobType: "orders", Kind: kind,
			Options: map[string]any{ResourceNameVersionOption: ResourceNameVersionLegacy},
		}
	}

	if got := legacy("eventbus", TaskTopology).Name(); got != "eventbus.orders" {
		t.Fatalf("legacy task = %q", got)
	}
	if got := legacy("eventbus", EventTopology).Name(); got != "eventbus.event.orders" {
		t.Fatalf("legacy event = %q", got)
	}
	if got := legacy("", TaskTopology).Name(); got != "orders" {
		t.Fatalf("legacy without namespace = %q", got)
	}
	if got := legacy("eventbus", TaskTopology).NameWithSeparator("-"); got != "eventbus-orders" {
		t.Fatalf("legacy with separator = %q", got)
	}
	if got := legacy("eventbus", EventTopology).ConsumerName("audit"); got != "eventbus.event.orders.audit" {
		t.Fatalf("legacy consumer = %q", got)
	}
	if got := legacy("eventbus", TaskTopology).ConsumerName(""); got != "eventbus.orders.group" {
		t.Fatalf("legacy default consumer = %q", got)
	}
	if got := legacy("eventbus", TaskTopology).LegacyNameWithSeparator("."); got != "eventbus.orders" {
		t.Fatalf("explicit legacy name = %q", got)
	}

	// Anything other than the exact legacy marker keeps the v2 layout, so a
	// typo or a wrong type can never silently select the aliasing-prone layout.
	for name, options := range map[string]map[string]any{
		"nil options":   nil,
		"v2 marker":     {ResourceNameVersionOption: ResourceNameVersionV2},
		"unknown value": {ResourceNameVersionOption: "legacy2"},
		"wrong type":    {ResourceNameVersionOption: true},
	} {
		topo := Topology{Namespace: "eventbus", JobType: "orders", Kind: TaskTopology, Options: options}
		if got, want := topo.Name(), "eb2."+wantTaskTuple; got != want {
			t.Fatalf("%s: name = %q, want the v2 name %q", name, got, want)
		}
	}
}

func TestTopologyKindString(t *testing.T) {
	if got := TaskTopology.String(); got != "task" {
		t.Fatalf("task = %q", got)
	}
	if got := EventTopology.String(); got != "event" {
		t.Fatalf("event = %q", got)
	}
	// Unknown kinds fall back to "task"; Validate rejects them separately.
	if got := TopologyKind(9).String(); got != "task" {
		t.Fatalf("unknown = %q", got)
	}
}

func TestDecisionKindString(t *testing.T) {
	for kind, want := range map[DecisionKind]string{
		DecisionAck: "ack", DecisionRetry: "retry", DecisionDeadLetter: "dlq", 0: "unknown", 99: "unknown",
	} {
		if got := kind.String(); got != want {
			t.Fatalf("kind %d = %q, want %q", kind, got, want)
		}
	}
}

func TestCapacityErrorMessageAndUnwrap(t *testing.T) {
	withTopology := &CapacityError{Transport: "redis", Topology: "orders", Resource: "ready", Current: 7, Limit: 5}
	if !errors.Is(withTopology, ErrCapacityExceeded) {
		t.Fatal("CapacityError must unwrap to ErrCapacityExceeded")
	}
	got := withTopology.Error()
	for _, part := range []string{"redis", "orders", "ready", "7/5", ErrCapacityExceeded.Error()} {
		if !strings.Contains(got, part) {
			t.Fatalf("message %q lacks %q", got, part)
		}
	}

	withoutTopology := &CapacityError{Transport: "nats", Resource: "streams", Current: 3, Limit: 2}
	got = withoutTopology.Error()
	if strings.Contains(got, "topology") {
		t.Fatalf("message without a topology mentions one: %q", got)
	}
	for _, part := range []string{"nats", "streams", "3/2"} {
		if !strings.Contains(got, part) {
			t.Fatalf("message %q lacks %q", got, part)
		}
	}

	// A nil receiver must not panic: errors.As and logging helpers can hit it.
	var nilErr *CapacityError
	if got := nilErr.Error(); got != ErrCapacityExceeded.Error() {
		t.Fatalf("nil receiver message = %q", got)
	}
	if !errors.Is(nilErr, ErrCapacityExceeded) {
		t.Fatal("nil CapacityError must still unwrap to the sentinel")
	}
}

func TestCapabilityHelpers(t *testing.T) {
	if got := (Capabilities{}).EffectiveDelayPrecision(); got != 0 {
		t.Fatalf("zero capabilities precision = %v", got)
	}
	if got := (Capabilities{DelayPrecision: time.Second}).EffectiveDelayPrecision(); got != time.Second {
		t.Fatalf("legacy mirror precision = %v", got)
	}
	structured := Capabilities{Delay: DelayCapabilities{Supported: true, Precision: 5 * time.Millisecond}, DelayPrecision: time.Second}
	if got := structured.EffectiveDelayPrecision(); got != 5*time.Millisecond {
		t.Fatalf("structured precision must win over the deprecated mirror, got %v", got)
	}

	if (Capabilities{}).SupportsBrokerOrdering() {
		t.Fatal("zero capabilities must not claim broker ordering")
	}
	processOnly := Capabilities{Order: OrderingCapabilities{Scope: OrderingKey, Coordination: ScopeProcess}}
	if processOnly.SupportsBrokerOrdering() {
		t.Fatal("process-scoped ordering is not broker ordering")
	}
	brokerNone := Capabilities{Order: OrderingCapabilities{Scope: OrderingNone, Coordination: ScopeBroker}}
	if brokerNone.SupportsBrokerOrdering() {
		t.Fatal("broker coordination without an ordering scope is not broker ordering")
	}
	broker := Capabilities{Order: OrderingCapabilities{Scope: OrderingKey, Coordination: ScopeBroker}}
	if !broker.SupportsBrokerOrdering() {
		t.Fatal("broker-coordinated key ordering must be reported")
	}
}

func TestNormalizeCapabilitiesKeepsExplicitStructuredFields(t *testing.T) {
	explicit := Capabilities{
		Delay:          DelayCapabilities{Supported: true, Precision: 2 * time.Second, Tiers: 3},
		Order:          OrderingCapabilities{Scope: OrderingKey, Coordination: ScopeBroker},
		DelayPrecision: time.Millisecond,
		Ordering:       true,
	}
	got := NormalizeCapabilities(explicit)
	if got.Delay.Precision != 2*time.Second || got.Delay.Tiers != 3 {
		t.Fatalf("explicit delay was overwritten: %#v", got.Delay)
	}
	if got.Order.Scope != OrderingKey {
		t.Fatalf("explicit ordering scope was overwritten: %#v", got.Order)
	}

	// Supported delay with no precision borrows the deprecated mirror.
	filled := NormalizeCapabilities(Capabilities{Delay: DelayCapabilities{Supported: true}, DelayPrecision: time.Second})
	if filled.Delay.Precision != time.Second {
		t.Fatalf("missing precision not inferred: %#v", filled.Delay)
	}
	// Nothing to infer from: stays unsupported.
	empty := NormalizeCapabilities(Capabilities{})
	if empty.Delay.Supported || empty.Order.Scope != OrderingNone {
		t.Fatalf("empty capabilities gained features: %#v", empty)
	}
}
