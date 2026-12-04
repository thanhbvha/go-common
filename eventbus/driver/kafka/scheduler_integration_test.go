//go:build integration

package kafka

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestKafkaDelaySchedulerRejectsRelatedPartitionMismatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	producer, err := kgo.NewClient(kgo.SeedBrokers(kafkaIntegrationBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	if err := producer.Ping(ctx); err != nil {
		kafkaFixtureUnavailable(t, err)
	}
	backend := newTestTransport(producer, nil).(*kafkaTransport)
	topo := transport.Topology{Namespace: "p56", JobType: fmt.Sprintf("partition-mismatch-%d", time.Now().UnixNano())}
	topics := append([]string{backend.mainTopic(topo), backend.dlqTopic(topo)}, backend.delayTopics(topo)...)
	topics = append(topics, backend.dlqAdminLockTopic(topo))
	created, err := backend.adm.CreateTopics(ctx, 2, 1, nil, backend.mainTopic(topo))
	if err != nil {
		t.Fatal(err)
	}
	if result := created[backend.mainTopic(topo)]; result.Err != nil {
		t.Fatal(result.Err)
	}
	defer backend.adm.DeleteTopics(context.Background(), topics...)
	if err := backend.EnsureTopology(ctx, topo); err == nil {
		t.Fatal("EnsureTopology accepted inconsistent related partition counts")
	}
	backend.mu.Lock()
	_, started := backend.sweepers[topo.Name()]
	backend.mu.Unlock()
	if started {
		t.Fatal("scheduler started for an invalid topology")
	}
}

func TestKafkaDelaySchedulerBoundedBurstAndOrderingKey(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	producer, err := kgo.NewClient(kgo.SeedBrokers(kafkaIntegrationBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	if err := producer.Ping(ctx); err != nil {
		kafkaFixtureUnavailable(t, err)
	}
	backend := newTestTransport(producer, nil).(*kafkaTransport)
	topo := transport.Topology{
		Namespace: "p56",
		JobType:   fmt.Sprintf("bounded-delay-%d", time.Now().UnixNano()),
		Options: map[string]any{
			"kafka.partitions":       int32(2),
			"kafka.delay_batch_size": 2,
		},
	}
	if err := backend.EnsureTopology(ctx, topo); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = backend.Close(context.Background())
		topics := append([]string{backend.mainTopic(topo), backend.dlqTopic(topo)}, backend.delayTopics(topo)...)
		topics = append(topics, backend.dlqAdminLockTopic(topo))
		_, _ = backend.adm.DeleteTopics(context.Background(), topics...)
	})
	runAt := time.Now().Add(1500 * time.Millisecond)
	for i := range 5 {
		payload := []byte(fmt.Sprintf(`{"v":3,"id":"delayed-%d","type":"task","attempt":1,"max_attempts":1,"run_at":%d,"ordering_key":"account-7","headers":{"traceparent":"trace-%d"}}`, i, runAt.UnixMilli(), i))
		if err := backend.PublishAt(ctx, topo, transport.Message{
			Payload: payload, OrderingKey: "account-7", Headers: map[string]string{"traceparent": fmt.Sprintf("trace-%d", i)},
		}, runAt); err != nil {
			t.Fatal(err)
		}
	}

	consumer, err := backend.newManualConsumer(
		kgo.ConsumerGroup(topo.Name()+"-verification"),
		kgo.ConsumeTopics(backend.mainTopic(topo)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.CloseAllowingRebalance()
	seen := make(map[string]struct{}, 5)
	partition := int32(-1)
	for len(seen) < 5 {
		fetches := consumer.PollRecords(ctx, 5-len(seen))
		if err := fetches.Err(); err != nil {
			t.Fatal(err)
		}
		for _, record := range fetches.Records() {
			if string(record.Key) != "account-7" {
				t.Fatalf("ordering key = %q", record.Key)
			}
			if partition == -1 {
				partition = record.Partition
			} else if record.Partition != partition {
				t.Fatalf("same ordering key reached partitions %d and %d", partition, record.Partition)
			}
			seen[string(record.Value)] = struct{}{}
		}
	}
	if elapsed := time.Since(runAt); elapsed > 8*time.Second {
		// A full bounded batch triggers a fast follow-up pass. The records remain
		// durable in Kafka, but a backlog no longer waits five seconds per batch.
		t.Fatalf("bounded burst drained too slowly: %v after deadline", elapsed)
	}
}

// The DLQ and delay topics may have fewer partitions than the main topic
// (WithAuxPartitions). A delayed message must still travel
// delay tier -> main topic, keep its ordering key on one main partition, and
// be lost or duplicated by none, whatever the partition counts differ by.
func TestKafkaDelayWorksWhenAuxPartitionsDifferFromMain(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	producer, err := kgo.NewClient(kgo.SeedBrokers(kafkaIntegrationBrokers(t)...))
	if err != nil {
		t.Fatal(err)
	}
	defer producer.Close()
	if err := producer.Ping(ctx); err != nil {
		kafkaFixtureUnavailable(t, err)
	}
	backend := newTestTransport(producer, nil).(*kafkaTransport)
	topo := transport.Topology{
		Namespace: "p7aux",
		JobType:   fmt.Sprintf("aux-delay-%d", time.Now().UnixNano()),
		Options: map[string]any{
			"kafka.partitions":       int32(8),
			kafkaAuxPartitionsOption: int32(2),
			"kafka.delay_batch_size": 5,
		},
	}
	if err := backend.EnsureTopology(ctx, topo); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = backend.Close(context.Background())
		topics := append([]string{backend.mainTopic(topo), backend.dlqTopic(topo)}, backend.delayTopics(topo)...)
		topics = append(topics, backend.dlqAdminLockTopic(topo))
		_, _ = backend.adm.DeleteTopics(context.Background(), topics...)
	})
	metadata, err := backend.adm.Metadata(ctx, append([]string{backend.mainTopic(topo)}, backend.auxTopics(topo)...)...)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(metadata.Topics[backend.mainTopic(topo)].Partitions); got != 8 {
		t.Fatalf("main topic has %d partitions, want 8", got)
	}
	for _, topic := range backend.auxTopics(topo) {
		if got := len(metadata.Topics[topic].Partitions); got != 2 {
			t.Fatalf("%s has %d partitions, want 2", topic, got)
		}
	}

	const keys, perKey = 6, 4
	runAt := time.Now().Add(1500 * time.Millisecond)
	for k := range keys {
		key := fmt.Sprintf("account-%d", k)
		for i := range perKey {
			id := fmt.Sprintf("%s-%d", key, i)
			payload := []byte(fmt.Sprintf(`{"v":3,"id":%q,"type":"task","attempt":1,"max_attempts":1,"run_at":%d,"ordering_key":%q}`, id, runAt.UnixMilli(), key))
			if err := backend.PublishAt(ctx, topo, transport.Message{Payload: payload, OrderingKey: key}, runAt); err != nil {
				t.Fatal(err)
			}
		}
	}

	consumer, err := backend.newManualConsumer(
		kgo.ConsumerGroup(topo.Name()+"-verification"),
		kgo.ConsumeTopics(backend.mainTopic(topo)),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.CloseAllowingRebalance()
	seen := make(map[string]int, keys*perKey)
	partitionOf := make(map[string]int32, keys)
	for len(seen) < keys*perKey {
		fetches := consumer.PollRecords(ctx, 50)
		if err := fetches.Err(); err != nil {
			t.Fatalf("after %d of %d messages: %v", len(seen), keys*perKey, err)
		}
		for _, record := range fetches.Records() {
			key := string(record.Key)
			if p, ok := partitionOf[key]; !ok {
				partitionOf[key] = record.Partition
			} else if p != record.Partition {
				t.Fatalf("key %q reached main partitions %d and %d", key, p, record.Partition)
			}
			seen[string(record.Value)]++
		}
	}
	// Drain a little longer: a duplicate would show up here.
	quiet, quietCancel := context.WithTimeout(ctx, 3*time.Second)
	defer quietCancel()
	for quiet.Err() == nil {
		for _, record := range consumer.PollRecords(quiet, 50).Records() {
			seen[string(record.Value)]++
		}
	}
	for value, n := range seen {
		if n != 1 {
			t.Fatalf("message %s delivered %d times", value, n)
		}
	}
	if len(seen) != keys*perKey {
		t.Fatalf("got %d distinct messages, want %d", len(seen), keys*perKey)
	}
}
