package kafka

import (
	"context"
	"errors"
	"sort"
	"strings"
	"testing"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
	"github.com/twmb/franz-go/pkg/kadm"
)

// ExpandPartitions is an explicit, operator-driven action: startup never calls
// it, because adding partitions remaps keys and can break per-key ordering.
// admin_test.go covers partial success and missing metadata; these cover the
// refusal and no-op paths and the response checks.

func expandTopology() transport.Topology {
	return transport.Topology{Namespace: "admin", JobType: "expand-more", Kind: transport.TaskTopology}
}

func expandTopics(backend *kafkaTransport, topo transport.Topology) []string {
	return append([]string{backend.mainTopic(topo), backend.dlqTopic(topo)}, backend.delayTopics(topo)...)
}

func TestExpandPartitionsRejectsInvalidInput(t *testing.T) {
	topo := expandTopology()
	backend := &kafkaTransport{}
	topics := expandTopics(backend, topo)
	backend.adm = &fakeKafkaAdmin{metadata: kafkaAdminMetadata(topics, 2, 1)}

	for _, target := range []int32{0, -3} {
		if _, err := backend.ExpandPartitions(context.Background(), topo, target); err == nil || !strings.Contains(err.Error(), "must be positive") {
			t.Fatalf("target %d: err = %v, want a positive-target error", target, err)
		}
	}

	invalid := transport.Topology{JobType: "bad", Options: map[string]any{"kafka.partitions": int32(0)}}
	if _, err := backend.ExpandPartitions(context.Background(), invalid, 4); err == nil {
		t.Fatal("an invalid topology was accepted")
	}
}

func TestExpandPartitionsToSameCountChangesNothing(t *testing.T) {
	topo := expandTopology()
	backend := &kafkaTransport{}
	topics := expandTopics(backend, topo)
	admin := &fakeKafkaAdmin{metadata: kafkaAdminMetadata(topics, 3, 1)}
	backend.adm = admin

	result, err := backend.ExpandPartitions(context.Background(), topo, 3)
	if err != nil {
		t.Fatal(err)
	}
	if result.Previous != 3 || result.Target != 3 {
		t.Fatalf("result = %+v", result)
	}
	if len(admin.partitionCalls) != 0 {
		t.Fatalf("a no-op expansion called CreatePartitions for %v", admin.partitionCalls)
	}
	for _, topic := range topics {
		if !result.Topics[topic] {
			t.Fatalf("topic %q not reported as already at target", topic)
		}
	}
}

func TestExpandPartitionsRefusesToShrinkAndTouchesNothing(t *testing.T) {
	topo := expandTopology()
	backend := &kafkaTransport{}
	admin := &fakeKafkaAdmin{metadata: kafkaAdminMetadata(expandTopics(backend, topo), 4, 1)}
	backend.adm = admin

	result, err := backend.ExpandPartitions(context.Background(), topo, 2)
	if err == nil || !strings.Contains(err.Error(), "cannot decrease from 4 to 2") {
		t.Fatalf("err = %v, want a refusal to decrease", err)
	}
	if result.Previous != 4 || len(admin.partitionCalls) != 0 {
		t.Fatalf("previous=%d calls=%v: a refused shrink must not change anything", result.Previous, admin.partitionCalls)
	}
}

func TestExpandPartitionsRejectsRelatedTopicsWithDifferentCounts(t *testing.T) {
	topo := expandTopology()
	backend := &kafkaTransport{}
	topics := expandTopics(backend, topo)
	metadata := kafkaAdminMetadata(topics, 2, 1)
	// One delay topic has drifted to three partitions.
	drifted := kafkaAdminMetadata(topics[len(topics)-1:], 3, 1)
	metadata.Topics[topics[len(topics)-1]] = drifted.Topics[topics[len(topics)-1]]
	admin := &fakeKafkaAdmin{metadata: metadata}
	backend.adm = admin

	_, err := backend.ExpandPartitions(context.Background(), topo, 6)
	if err == nil || !strings.Contains(err.Error(), "has 3 partitions, want 2") {
		t.Fatalf("err = %v, want a drift error", err)
	}
	if len(admin.partitionCalls) != 0 {
		t.Fatalf("expanded %v despite drifting related topics", admin.partitionCalls)
	}
}

func TestExpandPartitionsReportsBrokerTopicError(t *testing.T) {
	topo := expandTopology()
	backend := &kafkaTransport{}
	topics := expandTopics(backend, topo)
	metadata := kafkaAdminMetadata(topics, 2, 1)
	detail := metadata.Topics[topics[0]]
	detail.Err = errors.New("synthetic metadata failure")
	metadata.Topics[topics[0]] = detail
	backend.adm = &fakeKafkaAdmin{metadata: metadata}

	_, err := backend.ExpandPartitions(context.Background(), topo, 4)
	if err == nil || !strings.Contains(err.Error(), "synthetic metadata failure") {
		t.Fatalf("err = %v, want the broker topic error", err)
	}
}

func TestExpandPartitionsExpandsEveryRelatedTopicInSortedOrder(t *testing.T) {
	topo := expandTopology()
	backend := &kafkaTransport{}
	topics := expandTopics(backend, topo)
	admin := &fakeKafkaAdmin{metadata: kafkaAdminMetadata(topics, 2, 1)}
	backend.adm = admin

	result, err := backend.ExpandPartitions(context.Background(), topo, 5)
	if err != nil {
		t.Fatal(err)
	}
	want := append([]string(nil), topics...)
	sort.Strings(want)
	if strings.Join(admin.partitionCalls, ",") != strings.Join(want, ",") {
		t.Fatalf("expanded %v, want every topic in sorted order %v", admin.partitionCalls, want)
	}
	if result.Previous != 2 || result.Target != 5 || len(result.Topics) != len(topics) {
		t.Fatalf("result = %+v", result)
	}
}

func TestExpandPartitionsSkipsDelayTopicsWhenDelayIsDisabled(t *testing.T) {
	topo := expandTopology()
	topo.Options = map[string]any{"eventbus.delay_disabled": true}
	backend := &kafkaTransport{}
	topics := []string{backend.mainTopic(topo), backend.dlqTopic(topo)}
	admin := &fakeKafkaAdmin{metadata: kafkaAdminMetadata(topics, 1, 1)}
	backend.adm = admin

	if _, err := backend.ExpandPartitions(context.Background(), topo, 2); err != nil {
		t.Fatal(err)
	}
	if len(admin.partitionCalls) != 2 {
		t.Fatalf("expanded %v, want only the main and DLQ topics", admin.partitionCalls)
	}
}

type emptyResponseAdmin struct{ fakeKafkaAdmin }

func (*emptyResponseAdmin) CreatePartitions(context.Context, int, ...string) (kadm.CreatePartitionsResponses, error) {
	return kadm.CreatePartitionsResponses{}, nil
}

type failingPartitionsAdmin struct {
	fakeKafkaAdmin
	err error
}

func (a *failingPartitionsAdmin) CreatePartitions(context.Context, int, ...string) (kadm.CreatePartitionsResponses, error) {
	return nil, a.err
}

func TestExpandPartitionsRejectsMissingOrFailedBrokerResponses(t *testing.T) {
	topo := expandTopology()
	base := &kafkaTransport{}
	topics := expandTopics(base, topo)
	metadata := kafkaAdminMetadata(topics, 2, 1)

	t.Run("response lacks the topic", func(t *testing.T) {
		backend := &kafkaTransport{adm: &emptyResponseAdmin{fakeKafkaAdmin{metadata: metadata}}}
		result, err := backend.ExpandPartitions(context.Background(), topo, 4)
		var partial *PartitionExpansionError
		if !errors.As(err, &partial) || !strings.Contains(err.Error(), "missing broker response") {
			t.Fatalf("err = %v, want a missing-response PartitionExpansionError", err)
		}
		if len(result.Topics) != 0 {
			t.Fatalf("reported %v as expanded without a response", result.Topics)
		}
	})

	t.Run("call fails", func(t *testing.T) {
		cause := errors.New("broker down")
		backend := &kafkaTransport{adm: &failingPartitionsAdmin{fakeKafkaAdmin{metadata: metadata}, cause}}
		_, err := backend.ExpandPartitions(context.Background(), topo, 4)
		var partial *PartitionExpansionError
		if !errors.As(err, &partial) || !errors.Is(err, cause) {
			t.Fatalf("err = %v, want a PartitionExpansionError wrapping the cause", err)
		}
	})
}
