package kafka

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
	"github.com/twmb/franz-go/pkg/kadm"
)

// Stats feed dashboards and the "is it safe to drain" decision, so the numbers
// themselves are asserted: pending is the consumer-group lag, delayed is the
// backlog of the delay tiers, and DLQ is what the admin cursor has not passed.

func statsTopology(kind transport.TopologyKind) transport.Topology {
	topo := transport.Topology{Namespace: "stats", JobType: "orders", Kind: kind}
	if kind == transport.EventTopology {
		topo.Options = map[string]any{kafkaEventLayoutOption: kafkaTargetedLayoutV1}
	}
	return topo
}

// statsAdmin builds a fake whose topics have the given end offsets (one
// partition each), starting at offset 0 with nothing committed.
func statsAdmin(ends map[string]int64) *fakeKafkaAdmin {
	admin := &fakeKafkaAdmin{
		starts:  map[string]map[int32]int64{},
		ends:    map[string]map[int32]int64{},
		commits: map[string]map[string]map[int32]int64{},
	}
	names := make([]string, 0, len(ends))
	for topic, end := range ends {
		admin.starts[topic] = map[int32]int64{0: 0}
		admin.ends[topic] = map[int32]int64{0: end}
		names = append(names, topic)
	}
	admin.metadata = kafkaAdminMetadata(names, 1, 1)
	return admin
}

func TestStatsForATaskReportsPendingDelayedAndDLQ(t *testing.T) {
	topo := statsTopology(transport.TaskTopology)
	backend := &kafkaTransport{}
	group := kafkaConsumerGroup(topo, "")

	ends := map[string]int64{backend.mainTopic(topo): 10, backend.dlqTopic(topo): 4}
	for _, tier := range delayTiers {
		ends[backend.delayTopic(topo, tier)] = 0
	}
	ends[backend.delayTopic(topo, delayTiers[1])] = 3 // 3 messages waiting in the one-minute tier
	admin := statsAdmin(ends)
	// The consumer group has committed 6 of the 10 main records.
	admin.commits[group] = map[string]map[int32]int64{backend.mainTopic(topo): {0: 6}}
	backend.adm = admin

	stats, err := backend.Stats(context.Background(), topo)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Pending != 4 || stats.Lag != 4 {
		t.Fatalf("pending/lag = %d/%d, want 4/4 (10 produced, 6 committed)", stats.Pending, stats.Lag)
	}
	if stats.Delayed != 3 {
		t.Fatalf("delayed = %d, want 3", stats.Delayed)
	}
	if stats.DLQ != 4 {
		t.Fatalf("dlq = %d, want 4 (nothing passed by the admin cursor)", stats.DLQ)
	}
	if !stats.LagKnown {
		t.Fatal("lag must be reported as known")
	}
	if stats.OldestAgeKnown {
		t.Fatal("oldest age cannot be known while messages are pending")
	}
}

func TestStatsAreZeroAndOldestAgeKnownWhenCaughtUp(t *testing.T) {
	topo := statsTopology(transport.TaskTopology)
	backend := &kafkaTransport{}
	group := kafkaConsumerGroup(topo, "")
	ends := map[string]int64{backend.mainTopic(topo): 5, backend.dlqTopic(topo): 0}
	for _, tier := range delayTiers {
		ends[backend.delayTopic(topo, tier)] = 0
	}
	admin := statsAdmin(ends)
	admin.commits[group] = map[string]map[int32]int64{backend.mainTopic(topo): {0: 5}}
	backend.adm = admin

	stats, err := backend.Stats(context.Background(), topo)
	if err != nil {
		t.Fatal(err)
	}
	if stats.Pending != 0 || stats.Delayed != 0 || stats.DLQ != 0 || !stats.OldestAgeKnown {
		t.Fatalf("stats = %+v, want all zero with a known oldest age", stats)
	}
}

// recordingAdmin remembers every topic whose end offsets were requested, so a
// test can assert which topics a call looked at, not only what it returned.
type recordingAdmin struct {
	fakeKafkaAdmin
	requested []string
}

func (a *recordingAdmin) ListEndOffsets(ctx context.Context, topics ...string) (kadm.ListedOffsets, error) {
	a.requested = append(a.requested, topics...)
	return a.fakeKafkaAdmin.ListEndOffsets(ctx, topics...)
}

func TestStatsWithDelayDisabledNeverLooksUpDelayTopics(t *testing.T) {
	topo := statsTopology(transport.TaskTopology)
	topo.Options = map[string]any{"eventbus.delay_disabled": true}
	backend := &kafkaTransport{}
	base := statsAdmin(map[string]int64{backend.mainTopic(topo): 2, backend.dlqTopic(topo): 0})
	admin := &recordingAdmin{fakeKafkaAdmin: *base}
	backend.adm = admin

	stats, err := backend.Stats(context.Background(), topo)
	if err != nil {
		t.Fatalf("Stats on a delay-disabled topology failed: %v", err)
	}
	if stats.Pending != 2 || stats.Delayed != 0 {
		t.Fatalf("stats = %+v, want pending 2 and no delayed", stats)
	}
	// Those topics are never created for a delay-disabled topology, so asking
	// the broker about them would report missing topics or stall on metadata.
	if len(admin.requested) == 0 {
		t.Fatal("no topics were requested; the assertion below would pass vacuously")
	}
	for _, topic := range admin.requested {
		for _, tier := range delayTiers {
			if topic == backend.delayTopic(topo, tier) || topic == backend.targetedDelayTopic(topo, tier) {
				t.Fatalf("Stats looked up delay topic %q on a delay-disabled topology (requested %v)", topic, admin.requested)
			}
		}
	}
}

func TestStatsRejectsAnInvalidTopology(t *testing.T) {
	backend := &kafkaTransport{adm: &fakeKafkaAdmin{}}
	invalid := transport.Topology{JobType: "bad", Options: map[string]any{"kafka.partitions": int32(0)}}
	if _, err := backend.Stats(context.Background(), invalid); err == nil {
		t.Fatal("Stats accepted an invalid topology")
	}
}

type failingOffsetsAdmin struct {
	fakeKafkaAdmin
	err error
}

func (a *failingOffsetsAdmin) ListEndOffsets(context.Context, ...string) (kadm.ListedOffsets, error) {
	return nil, a.err
}

func TestStatsPropagatesBrokerFailures(t *testing.T) {
	topo := statsTopology(transport.TaskTopology)
	cause := errors.New("broker unreachable")
	backend := &kafkaTransport{adm: &failingOffsetsAdmin{fakeKafkaAdmin{}, cause}}
	if _, err := backend.Stats(context.Background(), topo); !errors.Is(err, cause) {
		t.Fatalf("err = %v, want the broker failure to reach the caller", err)
	}
}

func TestSubscriptionStatsRequiresAnEventSubscriber(t *testing.T) {
	backend := &kafkaTransport{adm: &fakeKafkaAdmin{}}
	for name, sub := range map[string]transport.Subscription{
		"task topology": {Topology: statsTopology(transport.TaskTopology), Group: "audit"},
		"missing group": {Topology: statsTopology(transport.EventTopology), Group: ""},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := backend.SubscriptionStats(context.Background(), sub); err == nil || !strings.Contains(err.Error(), "event subscriber required") {
				t.Fatalf("err = %v, want 'event subscriber required'", err)
			}
		})
	}
}

func TestSubscriptionStatsReportsOneGroupsLag(t *testing.T) {
	topo := statsTopology(transport.EventTopology)
	backend := &kafkaTransport{}
	group := kafkaConsumerGroup(topo, "audit")
	main, private := backend.mainTopic(topo), backend.privateReadyTopic(topo, "audit")
	admin := statsAdmin(map[string]int64{main: 8, private: 2})
	admin.commits[group] = map[string]map[int32]int64{main: {0: 5}, private: {0: 2}}
	backend.adm = admin

	stats, err := backend.SubscriptionStats(context.Background(), transport.Subscription{Topology: topo, Group: "audit"})
	if err != nil {
		t.Fatal(err)
	}
	// 3 unread on the shared log plus 0 on the private retry topic.
	if stats.Pending != 3 || stats.Lag != 3 || !stats.LagKnown {
		t.Fatalf("stats = %+v, want pending 3", stats)
	}
	// Delayed is shared across groups and cannot be attributed to one of them.
	if stats.Delayed != 0 {
		t.Fatalf("delayed = %d, want 0 (unknown per subscriber)", stats.Delayed)
	}
}

func TestRequeueRejectsOversizedBatchesBeforeTouchingTheBroker(t *testing.T) {
	topo := statsTopology(transport.TaskTopology)
	admin := &fakeKafkaAdmin{}
	backend := &kafkaTransport{adm: admin}

	tooMany := make([]string, maxDLQAdminBatch+1)
	for i := range tooMany {
		tooMany[i] = kafkaDLQID(0, int64(i))
	}
	err := backend.Requeue(context.Background(), topo, tooMany)
	if err == nil {
		t.Fatalf("Requeue accepted %d IDs, the limit is %d", len(tooMany), maxDLQAdminBatch)
	}
	if len(admin.commits) != 0 || admin.listEndCalls != 0 {
		t.Fatalf("an oversized batch reached the broker: commits=%v listEnd=%d", admin.commits, admin.listEndCalls)
	}
}

func TestRequeueRejectsAnInvalidTopologyAndMalformedIDs(t *testing.T) {
	admin := &fakeKafkaAdmin{}
	backend := &kafkaTransport{adm: admin}

	invalid := transport.Topology{JobType: "bad", Options: map[string]any{"kafka.partitions": int32(0)}}
	if err := backend.Requeue(context.Background(), invalid, []string{"0:0"}); err == nil {
		t.Fatal("Requeue accepted an invalid topology")
	}

	// An event topology without the targeted layout would broadcast retries to
	// every subscriber group; it must be refused before any record is read.
	untargeted := transport.Topology{Namespace: "stats", JobType: "orders", Kind: transport.EventTopology}
	if err := backend.Requeue(context.Background(), untargeted, []string{"0:0"}); err == nil {
		t.Fatal("Requeue accepted an event topology without the targeted layout")
	}

	if err := backend.Requeue(context.Background(), statsTopology(transport.TaskTopology), []string{"not-an-id"}); err == nil {
		t.Fatal("Requeue accepted a malformed dead-letter ID")
	}
	if admin.listEndCalls != 0 || len(admin.commits) != 0 {
		t.Fatalf("a rejected request touched the broker: listEnd=%d commits=%v", admin.listEndCalls, admin.commits)
	}
}
