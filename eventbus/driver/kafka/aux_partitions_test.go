package kafka

import (
	"context"
	"errors"
	"sort"
	"strings"
	"testing"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// WithAuxPartitions sizes the DLQ and delay topics separately from the main
// topic. Unset it must change nothing, so topologies created before the option
// existed (every topic with one count) keep starting.

func auxTopology(kind transport.TopologyKind, options map[string]any) transport.Topology {
	if kind == transport.EventTopology {
		options[kafkaEventLayoutOption] = kafkaTargetedLayoutV1
	}
	return transport.Topology{Namespace: "aux", JobType: "orders", Kind: kind, Options: options}
}

// withoutScheduler pre-registers a sweeper so EnsureTopology stops before it
// starts a real delay scheduler (that needs a live client).
func withoutScheduler(backend *kafkaTransport, topo transport.Topology) *kafkaTransport {
	backend.sweepers = map[string]*delaySchedulerHandle{topo.Name(): nil}
	return backend
}

func partitionsOf(admin *fakeKafkaAdmin, topic string) int {
	return len(admin.metadata.Topics[topic].Partitions)
}

func TestPartitionCountHelpers(t *testing.T) {
	for _, tt := range []struct {
		name      string
		options   map[string]any
		main, aux int32
	}{
		{"nothing set", map[string]any{}, 1, 1},
		{"only main", map[string]any{"kafka.partitions": int32(8)}, 8, 8},
		{"main and aux", map[string]any{"kafka.partitions": int32(8), kafkaAuxPartitionsOption: int32(2)}, 8, 2},
		{"only aux", map[string]any{kafkaAuxPartitionsOption: int32(3)}, 1, 3},
	} {
		topo := auxTopology(transport.TaskTopology, tt.options)
		if got := mainPartitions(topo); got != tt.main {
			t.Errorf("%s: main = %d, want %d", tt.name, got, tt.main)
		}
		if got := auxPartitions(topo); got != tt.aux {
			t.Errorf("%s: aux = %d, want %d", tt.name, got, tt.aux)
		}
	}
}

func TestEnsureTopologyUnsetAuxKeepsOneCountAndOneCall(t *testing.T) {
	admin := &fakeKafkaAdmin{}
	topo := auxTopology(transport.TaskTopology, map[string]any{"kafka.partitions": int32(6)})
	backend := withoutScheduler(&kafkaTransport{adm: admin}, topo)
	if err := backend.EnsureTopology(context.Background(), topo); err != nil {
		t.Fatal(err)
	}
	// One call for every data topic, as before the option, plus the control call.
	if len(admin.createTopicCalls) != 2 || admin.createTopicCalls[0].partitions != 6 {
		t.Fatalf("create calls = %+v", admin.createTopicCalls)
	}
	for _, topic := range append([]string{backend.mainTopic(topo), backend.dlqTopic(topo)}, backend.delayTopics(topo)...) {
		if got := partitionsOf(admin, topic); got != 6 {
			t.Errorf("%s has %d partitions, want 6", topic, got)
		}
	}
}

func TestEnsureTopologyCreatesAuxTopicsWithTheirOwnCount(t *testing.T) {
	for _, kind := range []transport.TopologyKind{transport.TaskTopology, transport.EventTopology} {
		admin := &fakeKafkaAdmin{}
		topo := auxTopology(kind, map[string]any{"kafka.partitions": int32(8), kafkaAuxPartitionsOption: int32(2)})
		backend := withoutScheduler(&kafkaTransport{adm: admin}, topo)
		if err := backend.EnsureTopology(context.Background(), topo); err != nil {
			t.Fatal(err)
		}
		if got := partitionsOf(admin, backend.mainTopic(topo)); got != 8 {
			t.Errorf("kind %v: main has %d partitions, want 8", kind, got)
		}
		aux := backend.auxTopics(topo)
		if kind == transport.EventTopology && len(aux) != 7 { // dlq + 3 delay + 3 targeted delay
			t.Errorf("event aux topics = %d, want 7: %v", len(aux), aux)
		}
		if kind == transport.TaskTopology && len(aux) != 4 { // dlq + 3 delay
			t.Errorf("task aux topics = %d, want 4: %v", len(aux), aux)
		}
		for _, topic := range aux {
			if got := partitionsOf(admin, topic); got != 2 {
				t.Errorf("kind %v: %s has %d partitions, want 2", kind, topic, got)
			}
		}
	}
}

func TestEnsureTopologyDelayDisabledHasOnlyTheDLQAsAux(t *testing.T) {
	topo := auxTopology(transport.TaskTopology, map[string]any{"kafka.partitions": int32(4), kafkaAuxPartitionsOption: int32(1), "kafka.delay_disabled": true})
	backend := &kafkaTransport{}
	if got := backend.auxTopics(topo); len(got) != 1 || got[0] != backend.dlqTopic(topo) {
		t.Fatalf("aux topics = %v, want only the DLQ", got)
	}
}

// A topology created by an older driver has every topic at one count. Declaring
// it with an aux count that differs must fail loudly (Kafka cannot shrink), not
// silently run with mismatched topics.
func TestEnsureTopologyRejectsAuxCountThatDiffersFromExistingTopics(t *testing.T) {
	probe := &kafkaTransport{}
	topo := auxTopology(transport.TaskTopology, map[string]any{"kafka.partitions": int32(8)})
	all := append([]string{probe.mainTopic(topo), probe.dlqTopic(topo)}, probe.delayTopics(topo)...)
	admin := &fakeKafkaAdmin{metadata: kafkaAdminMetadata(all, 8, 1)}
	backend := &kafkaTransport{adm: admin}

	topo.Options[kafkaAuxPartitionsOption] = int32(2)
	err := backend.EnsureTopology(context.Background(), topo)
	var mismatch *topicPartitionMismatchError
	if !errors.As(err, &mismatch) || mismatch.got != 8 || mismatch.want != 2 {
		t.Fatalf("err = %v, want a partition mismatch (8 existing, 2 wanted)", err)
	}
}

func TestExpandPartitionsLeavesAuxTopicsAloneWhenTheyAreSeparate(t *testing.T) {
	topo := auxTopology(transport.TaskTopology, map[string]any{"kafka.partitions": int32(2), kafkaAuxPartitionsOption: int32(1)})
	backend := &kafkaTransport{}
	admin := &fakeKafkaAdmin{metadata: kafkaAdminMetadata([]string{backend.mainTopic(topo)}, 2, 1)}
	backend.adm = admin

	result, err := backend.ExpandPartitions(context.Background(), topo, 5)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(admin.partitionCalls, ",") != backend.mainTopic(topo) || result.Previous != 2 || len(result.Topics) != 1 {
		t.Fatalf("expanded %v, result %+v; want only the main topic", admin.partitionCalls, result)
	}
}

func TestExpandPartitionsStillExpandsAuxTopicsWhenNotSeparate(t *testing.T) {
	topo := auxTopology(transport.TaskTopology, map[string]any{"kafka.partitions": int32(2)})
	backend := &kafkaTransport{}
	topics := append([]string{backend.mainTopic(topo)}, backend.auxTopics(topo)...)
	admin := &fakeKafkaAdmin{metadata: kafkaAdminMetadata(topics, 2, 1)}
	backend.adm = admin

	if _, err := backend.ExpandPartitions(context.Background(), topo, 4); err != nil {
		t.Fatal(err)
	}
	want := append([]string(nil), topics...)
	sort.Strings(want)
	if strings.Join(admin.partitionCalls, ",") != strings.Join(want, ",") {
		t.Fatalf("expanded %v, want %v", admin.partitionCalls, want)
	}
}

func TestExpandAuxPartitionsExpandsOnlyAuxTopics(t *testing.T) {
	topo := auxTopology(transport.TaskTopology, map[string]any{"kafka.partitions": int32(8), kafkaAuxPartitionsOption: int32(1)})
	backend := &kafkaTransport{}
	admin := &fakeKafkaAdmin{metadata: kafkaAdminMetadata(backend.auxTopics(topo), 1, 1)}
	backend.adm = admin

	result, err := backend.ExpandAuxPartitions(context.Background(), topo, 3)
	if err != nil {
		t.Fatal(err)
	}
	want := append([]string(nil), backend.auxTopics(topo)...)
	sort.Strings(want)
	if strings.Join(admin.partitionCalls, ",") != strings.Join(want, ",") || result.Previous != 1 {
		t.Fatalf("expanded %v (result %+v), want %v", admin.partitionCalls, result, want)
	}
	for _, topic := range admin.partitionCalls {
		if topic == backend.mainTopic(topo) {
			t.Fatal("ExpandAuxPartitions touched the main topic")
		}
	}
}

func TestExpandAuxPartitionsRefusesWhenAuxIsNotSeparate(t *testing.T) {
	topo := auxTopology(transport.TaskTopology, map[string]any{"kafka.partitions": int32(2)})
	backend := &kafkaTransport{}
	admin := &fakeKafkaAdmin{metadata: kafkaAdminMetadata(backend.auxTopics(topo), 2, 1)}
	backend.adm = admin

	if _, err := backend.ExpandAuxPartitions(context.Background(), topo, 4); err == nil || !strings.Contains(err.Error(), "use ExpandPartitions") {
		t.Fatalf("err = %v, want a refusal that points at ExpandPartitions", err)
	}
	if len(admin.partitionCalls) != 0 {
		t.Fatalf("touched %v", admin.partitionCalls)
	}
}

// An event's subscriber retry topics feed back into the main flow, so they
// follow the main count, never the aux count: ExpandPartitions must move them
// with the main topic and leave the separate aux topics alone.
func TestExpandPartitionsMovesSubscriberRetryTopicsWithTheMainTopic(t *testing.T) {
	topo := auxTopology(transport.EventTopology, map[string]any{"kafka.partitions": int32(2), kafkaAuxPartitionsOption: int32(1)})
	backend := &kafkaTransport{}
	private := backend.privateReadyTopic(topo, "billing")
	marker := backend.subscriberMarkerTopic(topo, "billing")
	main := backend.mainTopic(topo)

	metadata := kafkaAdminMetadata([]string{main, private}, 2, 1)
	for name, detail := range kafkaAdminMetadata([]string{marker}, 1, 1).Topics {
		metadata.Topics[name] = detail // the marker is a 1-partition control topic
	}
	admin := &fakeKafkaAdmin{metadata: metadata}
	admin.configs = append(
		kafkaAdminConfigs([]string{private}, map[string]string{"cleanup.policy": "delete"}),
		kafkaAdminConfigs([]string{marker}, subscriberMarkerConfigs())...,
	)
	backend.adm = admin

	result, err := backend.ExpandPartitions(context.Background(), topo, 4)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{main, private}
	sort.Strings(want)
	if strings.Join(admin.partitionCalls, ",") != strings.Join(want, ",") {
		t.Fatalf("expanded %v, want main + subscriber retry topic %v", admin.partitionCalls, want)
	}
	if !result.Topics[private] || result.Topics[marker] {
		t.Fatalf("result = %+v", result)
	}
	for _, aux := range backend.auxTopics(topo) {
		if result.Topics[aux] {
			t.Fatalf("separate aux topic %q was expanded with the main topic", aux)
		}
	}
}

// A subscriber's private retry topic feeds back into the main flow, so it takes
// the main count even when the DLQ and delay topics are smaller.
func TestEnsureSubscriptionCreatesRetryTopicWithTheMainCount(t *testing.T) {
	topo := auxTopology(transport.EventTopology, map[string]any{
		"kafka.partitions": int32(6), kafkaAuxPartitionsOption: int32(2),
		"kafka.topic_configs": map[string]string{"cleanup.policy": "delete"}, // the registry check requires it
	})
	admin := &fakeKafkaAdmin{}
	backend := &kafkaTransport{adm: admin}
	admin.metadata = kafkaAdminMetadata([]string{backend.eventLayoutTopic(topo)}, 1, 1) // layout topic already exists

	if err := backend.EnsureSubscription(context.Background(), transport.Subscription{Topology: topo, Group: "billing"}); err != nil {
		t.Fatal(err)
	}
	if got := partitionsOf(admin, backend.privateReadyTopic(topo, "billing")); got != 6 {
		t.Fatalf("retry topic has %d partitions, want the main count 6 (not aux 2)", got)
	}
	if got := partitionsOf(admin, backend.subscriberMarkerTopic(topo, "billing")); got != 1 {
		t.Fatalf("marker topic has %d partitions, want 1", got)
	}
}
