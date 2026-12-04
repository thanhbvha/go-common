package nats

import (
	"strings"
	"testing"
	"time"

	gonats "github.com/nats-io/nats.go"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// JetStream streams, consumers and KV buckets are durable broker resources that
// already hold messages in production. Their names are therefore pinned to
// literals computed independently of this package (the tuple comes from the
// pinned transport naming test, the lane ID from sha256 outside Go): if any of
// these change, existing data is orphaned and consumers read an empty stream.
const (
	pinnedEventTuple = "AMEGK5TFNZ2GE5LTAVSXMZLOOQDG64TEMVZHG" // ("eventbus","event","orders")
	pinnedLaneID     = "dd40ae9672682d2b2ca1e65eaf590e90"      // sha256(name\x00"audit")[:16]
)

func pinnedTopology() transport.Topology {
	return transport.Topology{Namespace: "eventbus", JobType: "orders", Kind: transport.EventTopology}
}

func TestStreamAndBucketNamesArePinned(t *testing.T) {
	tr := &natsTransport{}
	topo := pinnedTopology()

	if got, want := tr.streamName(topo), "eventbus_eb2_"+pinnedEventTuple; got != want {
		t.Fatalf("stream = %q, want %q", got, want)
	}
	if got, want := tr.dlqStreamName(topo), "eventbus_dlq_eb2_"+pinnedEventTuple; got != want {
		t.Fatalf("dlq stream = %q, want %q", got, want)
	}
	if got, want := tr.kvBucketName(topo), "eventbus_delay_eb2_"+pinnedEventTuple; got != want {
		t.Fatalf("delay bucket = %q, want %q", got, want)
	}
	// Events publish to the stream's own name as the subject.
	if tr.broadcastSubject(topo) != tr.streamName(topo) {
		t.Fatalf("broadcast subject %q != stream %q", tr.broadcastSubject(topo), tr.streamName(topo))
	}
	// JetStream rejects '.', spaces and wildcards in stream names.
	for _, name := range []string{tr.streamName(topo), tr.dlqStreamName(topo), tr.kvBucketName(topo)} {
		if strings.ContainsAny(name, " .*>/\\") {
			t.Fatalf("name %q contains a character JetStream rejects", name)
		}
	}
}

func TestConsumerNameUsesTheGroupAndUnderscoreSeparator(t *testing.T) {
	tr := &natsTransport{}
	topo := pinnedTopology()
	sub := transport.Subscription{Topology: topo, Group: "g"}

	if got, want := tr.consumerName(sub), "eb2_"+pinnedEventTuple+"_c_AEAWO"; got != want {
		t.Fatalf("consumer = %q, want %q", got, want)
	}
	other := transport.Subscription{Topology: topo, Group: "h"}
	if tr.consumerName(sub) == tr.consumerName(other) {
		t.Fatal("different groups must not share a durable consumer")
	}
	if strings.ContainsAny(tr.consumerName(sub), " .*>") {
		t.Fatalf("consumer name %q contains a character JetStream rejects", tr.consumerName(sub))
	}
}

func TestRetryLaneNamesArePinnedAndVersioned(t *testing.T) {
	tr := &natsTransport{}
	topo := pinnedTopology()

	if got := tr.retryLaneID(topo, "audit"); got != pinnedLaneID {
		t.Fatalf("lane id = %q, want %q", got, pinnedLaneID)
	}
	if tr.retryLaneID(topo, "audit") == tr.retryLaneID(topo, "billing") {
		t.Fatal("different durables must not share a retry lane")
	}
	other := topo
	other.JobType = "invoices"
	if tr.retryLaneID(topo, "audit") == tr.retryLaneID(other, "audit") {
		t.Fatal("different topologies must not share a retry lane")
	}

	// Default layout is v2.
	if got, want := tr.retryStreamName(topo, "audit"), "eventbus_retry_v2_"+pinnedLaneID; got != want {
		t.Fatalf("retry stream = %q, want %q", got, want)
	}
	if got, want := tr.retrySubject(topo, "audit"), "eventbus.retry.v2."+pinnedLaneID; got != want {
		t.Fatalf("retry subject = %q, want %q", got, want)
	}
	if got, want := tr.retryConsumerName(topo, "audit"), "eventbus_retry_consumer_v2_"+pinnedLaneID; got != want {
		t.Fatalf("retry consumer = %q, want %q", got, want)
	}
	if got, want := tr.subscriberLaneKey(topo, "audit"), "subscriber.v2."+pinnedLaneID; got != want {
		t.Fatalf("lane key = %q, want %q", got, want)
	}

	// The indexed delay layout moves every retry resource to v3 so an older
	// driver cannot attach to, or write into, the new lanes.
	indexed := topo
	indexed.Options = map[string]any{natsDelayLayoutOption: natsDelayIndexedV3}
	if got, want := tr.retryStreamName(indexed, "audit"), "eventbus_retry_v3_"+pinnedLaneID; got != want {
		t.Fatalf("indexed retry stream = %q, want %q", got, want)
	}
	if got, want := tr.retrySubject(indexed, "audit"), "eventbus.retry.v3."+pinnedLaneID; got != want {
		t.Fatalf("indexed retry subject = %q, want %q", got, want)
	}
	if got, want := tr.retryConsumerName(indexed, "audit"), "eventbus_retry_consumer_v3_"+pinnedLaneID; got != want {
		t.Fatalf("indexed retry consumer = %q, want %q", got, want)
	}
	if got, want := tr.subscriberLaneKey(indexed, "audit"), "subscriber.v3."+pinnedLaneID; got != want {
		t.Fatalf("indexed lane key = %q, want %q", got, want)
	}
}

func TestTopologyDelayEnabled(t *testing.T) {
	for name, tc := range map[string]struct {
		options map[string]any
		want    bool
	}{
		"default":                     {nil, true},
		"disabled":                    {map[string]any{"eventbus.delay_disabled": true}, false},
		"explicitly enabled":          {map[string]any{"eventbus.delay_disabled": false}, true},
		"wrong type is not a disable": {map[string]any{"eventbus.delay_disabled": "true"}, true},
		"unrelated option":            {map[string]any{"nats.replicas": 3}, true},
	} {
		t.Run(name, func(t *testing.T) {
			if got := topologyDelayEnabled(transport.Topology{Options: tc.options}); got != tc.want {
				t.Fatalf("topologyDelayEnabled = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestTransportIdentityAndCapabilities(t *testing.T) {
	tr := New(nil)
	if tr.Name() != "nats" {
		t.Fatalf("name = %q", tr.Name())
	}
	caps := tr.Capabilities()
	if caps.Durability != transport.DurabilityBroker {
		t.Fatalf("durability = %v, want broker", caps.Durability)
	}
	if !caps.Delay.Supported || caps.Delay.Precision != time.Second || !caps.Delay.Optional {
		t.Fatalf("delay = %+v", caps.Delay)
	}
	if caps.Dedupe != transport.DedupeBrokerConfirmed {
		t.Fatalf("dedupe = %v", caps.Dedupe)
	}
	if caps.Settlement.Retry != transport.SettlementPublishBeforeSource || caps.Settlement.DLQ != transport.SettlementPublishBeforeSource {
		t.Fatalf("settlement = %+v: retry and DLQ must publish before touching the source", caps.Settlement)
	}
	if !caps.Admin.DLQ || !caps.Admin.CursorDLQ || !caps.Admin.Stats || !caps.Admin.SubscriptionStats {
		t.Fatalf("admin = %+v", caps.Admin)
	}
	if caps.Admin.Pause != transport.ScopeProcess {
		t.Fatalf("pause scope = %v, want process-local", caps.Admin.Pause)
	}
	// The deprecated mirror must agree with the structured field.
	if caps.DelayPrecision != caps.Delay.Precision {
		t.Fatalf("legacy precision %v != structured %v", caps.DelayPrecision, caps.Delay.Precision)
	}
	// Normalising must not change what the driver already reports.
	if got := transport.NormalizeCapabilities(caps); got.Delay != caps.Delay || got.Settlement != caps.Settlement {
		t.Fatalf("normalisation changed the reported capabilities: %+v vs %+v", got, caps)
	}
}

func TestOptionHelpersStoreValidatedOptions(t *testing.T) {
	validator := &natsTransport{}
	for _, tc := range []struct {
		name string
		opt  func(*transport.Topology)
		key  string
		want any
	}{
		{"max age", WithMaxAge(time.Hour), "nats.maxage", time.Hour},
		{"replicas", WithReplicas(3), "nats.replicas", 3},
		{"retention", WithRetention(gonats.WorkQueuePolicy), "nats.retention", gonats.WorkQueuePolicy},
		{"ack wait", WithAckWait(time.Minute), "nats.ack_wait", time.Minute},
		{"batch size", WithBatchSize(10), "nats.batch_size", 10},
		{"fetch timeout", WithFetchTimeout(time.Second), "nats.fetch_timeout", time.Second},
		{"delay batch size", WithDelayBatchSize(250), "nats.delay_batch_size", 250},
		{"delay lease", WithDelayLease(45 * time.Second), "nats.delay_lease", 45 * time.Second},
		{"duplicate window", WithDuplicateWindow(5 * time.Minute), "nats.duplicate_window", 5 * time.Minute},
		{"indexed delay layout", WithDelayLayoutIndexed(), natsDelayLayoutOption, natsDelayIndexedV3},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topo := transport.Topology{Namespace: "eventbus", JobType: "task", Kind: transport.TaskTopology}
			tc.opt(&topo)
			if got, ok := topo.Options[tc.key]; !ok || got != tc.want {
				t.Fatalf("option %q = %#v (present=%v), want %#v", tc.key, got, ok, tc.want)
			}
			if err := validator.ValidateTopology(topo); err != nil {
				t.Fatalf("a value written by its own helper was rejected: %v", err)
			}
		})
	}

	// The targeted event layout is only valid on events.
	event := pinnedTopology()
	WithEventLayoutTargeted()(&event)
	if event.Options[natsEventLayoutOption] != natsTargetedLayoutV1 {
		t.Fatalf("event layout option = %#v", event.Options[natsEventLayoutOption])
	}
	if err := validator.ValidateTopology(event); err != nil {
		t.Fatalf("targeted event layout rejected on an event: %v", err)
	}
	task := transport.Topology{Namespace: "eventbus", JobType: "task", Kind: transport.TaskTopology}
	WithEventLayoutTargeted()(&task)
	if err := validator.ValidateTopology(task); err == nil {
		t.Fatal("targeted event layout accepted on a task topology")
	}
}

func TestValidateTopologyAcceptsEveryBoundaryValue(t *testing.T) {
	validator := &natsTransport{}
	for name, options := range map[string]map[string]any{
		"replicas lower bound":  {"nats.replicas": 1},
		"replicas upper bound":  {"nats.replicas": 5},
		"limits retention":      {"nats.retention": gonats.LimitsPolicy},
		"interest retention":    {"nats.retention": gonats.InterestPolicy},
		"work queue retention":  {"nats.retention": gonats.WorkQueuePolicy},
		"delay batch lower":     {"nats.delay_batch_size": 1},
		"delay batch upper":     {"nats.delay_batch_size": 1000},
		"non-nats keys ignored": {"redis.anything": 1, "eventbus.concurrency": 4},
	} {
		t.Run(name, func(t *testing.T) {
			topo := transport.Topology{Namespace: "eventbus", JobType: "task", Kind: transport.TaskTopology, Options: options}
			if err := validator.ValidateTopology(topo); err != nil {
				t.Fatalf("valid options rejected: %v", err)
			}
		})
	}
}
