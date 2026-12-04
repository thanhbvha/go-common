package kafka

import (
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// Each option helper writes a driver option that ValidateTopology reads. These
// tests tie the two together: a helper that stores the wrong key or type would
// otherwise only fail against a real broker, because ValidateTopology rejects
// unknown "kafka." keys and wrong types.

func TestOptionHelpersStoreValidatedOptions(t *testing.T) {
	validator := &kafkaTransport{}
	tests := []struct {
		name string
		opt  func() map[string]any
		key  string
		want any
	}{
		{"partitions", func() map[string]any { return applyOption(t, WithPartitions(6)) }, "kafka.partitions", int32(6)},
		{"aux partitions", func() map[string]any { return applyOption(t, WithAuxPartitions(2)) }, "kafka.aux_partitions", int32(2)},
		{"replication", func() map[string]any { return applyOption(t, WithReplicationFactor(3)) }, "kafka.replication_factor", int16(3)},
		{"fetch max wait", func() map[string]any { return applyOption(t, WithFetchMaxWait(250*time.Millisecond)) }, "kafka.fetch_max_wait", 250 * time.Millisecond},
		{"fetch max bytes", func() map[string]any { return applyOption(t, WithFetchMaxBytes(1<<20)) }, "kafka.fetch_max_bytes", int32(1 << 20)},
		{"fetch min bytes", func() map[string]any { return applyOption(t, WithFetchMinBytes(1024)) }, "kafka.fetch_min_bytes", int32(1024)},
		{"fetch max partition bytes", func() map[string]any { return applyOption(t, WithFetchMaxPartitionBytes(2<<20)) }, "kafka.fetch_max_partition_bytes", int32(2 << 20)},
		{"max buffered records", func() map[string]any { return applyOption(t, WithMaxBufferedRecords(500)) }, "kafka.max_buffered_records", 500},
		{"max buffered bytes", func() map[string]any { return applyOption(t, WithMaxBufferedBytes(1<<24)) }, "kafka.max_buffered_bytes", 1 << 24},
		{"delay batch size", func() map[string]any { return applyOption(t, WithDelayBatchSize(250)) }, "kafka.delay_batch_size", 250},
		{"delay disabled", func() map[string]any { return applyOption(t, WithDelayDisabled()) }, "eventbus.delay_disabled", true},
		{"retention", func() map[string]any { return applyOption(t, WithRetention(48*time.Hour)) }, "kafka.retention_ms", 48 * time.Hour},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			options := tt.opt()
			if got, ok := options[tt.key]; !ok || got != tt.want {
				t.Fatalf("option %q = %#v (present=%v), want %#v", tt.key, got, ok, tt.want)
			}
			topo := transport.Topology{Namespace: "eventbus", JobType: "task", Kind: transport.TaskTopology, Options: options}
			if err := validator.ValidateTopology(topo); err != nil {
				t.Fatalf("a value written by its own helper was rejected: %v", err)
			}
		})
	}
}

func TestTopicConfigsOptionAndRetentionMerge(t *testing.T) {
	options := applyOption(t, WithTopicConfigs(map[string]string{"segment.bytes": "1048576", "cleanup.policy": "delete"}))
	topo := transport.Topology{Namespace: "eventbus", JobType: "task", Kind: transport.TaskTopology, Options: options}
	if err := (&kafkaTransport{}).ValidateTopology(topo); err != nil {
		t.Fatalf("valid topic configs rejected: %v", err)
	}

	got := topicConfigs(topo)
	if got["segment.bytes"] != "1048576" || got["cleanup.policy"] != "delete" || len(got) != 2 {
		t.Fatalf("topic configs = %#v", got)
	}
	// The returned map is a copy: changing it must not touch the caller's options.
	got["segment.bytes"] = "changed"
	if options["kafka.topic_configs"].(map[string]string)["segment.bytes"] != "1048576" {
		t.Fatal("topicConfigs returned the caller's map instead of a copy")
	}

	// Retention is translated to retention.ms and merged with explicit configs.
	topo.Options["kafka.retention_ms"] = 90 * time.Minute
	if got := topicConfigs(topo)["retention.ms"]; got != "5400000" {
		t.Fatalf("retention.ms = %q, want 5400000", got)
	}
	// A non-positive retention is ignored rather than sent to the broker.
	topo.Options["kafka.retention_ms"] = time.Duration(0)
	if _, ok := topicConfigs(topo)["retention.ms"]; ok {
		t.Fatal("zero retention must not produce retention.ms")
	}
	if got := topicConfigs(transport.Topology{}); len(got) != 0 {
		t.Fatalf("no options produced configs: %#v", got)
	}
}

func TestPointerConfigs(t *testing.T) {
	if got := pointerConfigs(nil); got != nil {
		t.Fatalf("nil configs = %#v, want nil", got)
	}
	if got := pointerConfigs(map[string]string{}); got != nil {
		t.Fatalf("empty configs = %#v, want nil", got)
	}
	source := map[string]string{"a": "1", "b": "2"}
	got := pointerConfigs(source)
	if len(got) != 2 || *got["a"] != "1" || *got["b"] != "2" {
		t.Fatalf("pointer configs = %#v", got)
	}
	// Every pointer must reference its own copy, not a shared loop variable.
	if got["a"] == got["b"] {
		t.Fatal("distinct keys share one pointer")
	}
	*got["a"] = "changed"
	if source["a"] != "1" {
		t.Fatal("pointer aliases the source map")
	}
}

func TestPartitionExpansionErrorUnwraps(t *testing.T) {
	cause := errBoom{}
	err := &PartitionExpansionError{Topic: "orders.delay", Err: cause}
	if got := err.Error(); got != `kafka: expand related topic "orders.delay": boom` {
		t.Fatalf("message = %q", got)
	}
	if err.Unwrap() != cause {
		t.Fatal("Unwrap must return the cause")
	}
}

type errBoom struct{}

func (errBoom) Error() string { return "boom" }

func applyOption(t *testing.T, opt eventbus.TopologyOption) map[string]any {
	t.Helper()
	topo := transport.Topology{Namespace: "eventbus", JobType: "task", Kind: transport.TaskTopology}
	opt(&topo)
	return topo.Options
}
