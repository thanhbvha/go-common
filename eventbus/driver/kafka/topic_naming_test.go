package kafka

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// Kafka topic names are durable broker resources: renaming one orphans the data
// in it. The suffixes below are therefore pinned, not derived from the code.

func namingTopology() transport.Topology {
	return transport.Topology{Namespace: "eventbus", JobType: "orders", Kind: transport.EventTopology}
}

func TestTopicNamesHaveStableSuffixes(t *testing.T) {
	tr := &kafkaTransport{}
	topo := namingTopology()
	base := topo.Name()

	if got := tr.mainTopic(topo); got != base {
		t.Fatalf("main topic = %q, want %q", got, base)
	}
	if got := tr.dlqTopic(topo); got != base+".dlq" {
		t.Fatalf("dlq topic = %q", got)
	}
	if got := tr.dlqAdminLockTopic(topo); got != base+".dlq-admin-lock" {
		t.Fatalf("dlq admin lock topic = %q", got)
	}
	if got := tr.privateReadyTopic(topo, "audit"); got != kafkaConsumerGroup(topo, "audit")+".retry-ready" {
		t.Fatalf("private ready topic = %q", got)
	}
	if got := tr.delayTopic(topo, time.Minute); got != base+".delay-1m0s" {
		t.Fatalf("delay topic = %q", got)
	}
	if got := tr.targetedDelayTopic(topo, 5*time.Second); got != base+".target-delay-5s" {
		t.Fatalf("targeted delay topic = %q", got)
	}
}

func TestDelayTopicsCoverEveryTierInOrder(t *testing.T) {
	tr := &kafkaTransport{}
	topo := namingTopology()
	base := topo.Name()

	if got := tr.delayTopics(topo); !equalStrings(got, []string{base + ".delay-5s", base + ".delay-1m0s", base + ".delay-5m0s"}) {
		t.Fatalf("delay topics = %v", got)
	}
	if got := tr.targetedDelayTopics(topo); !equalStrings(got, []string{base + ".target-delay-5s", base + ".target-delay-1m0s", base + ".target-delay-5m0s"}) {
		t.Fatalf("targeted delay topics = %v", got)
	}
	// Plain and targeted tiers must never share a topic.
	seen := map[string]bool{}
	for _, name := range append(tr.delayTopics(topo), tr.targetedDelayTopics(topo)...) {
		if seen[name] {
			t.Fatalf("topic %q is used by two delay tiers", name)
		}
		seen[name] = true
	}
}

func TestTopologyDelayEnabled(t *testing.T) {
	for name, tc := range map[string]struct {
		options map[string]any
		want    bool
	}{
		"default":                       {nil, true},
		"core delay disabled":           {map[string]any{"eventbus.delay_disabled": true}, false},
		"driver delay disabled":         {map[string]any{"kafka.delay_disabled": true}, false},
		"explicitly not disabled":       {map[string]any{"eventbus.delay_disabled": false}, true},
		"wrong type is not a disable":   {map[string]any{"eventbus.delay_disabled": "true"}, true},
		"either flag is enough":         {map[string]any{"eventbus.delay_disabled": false, "kafka.delay_disabled": true}, false},
		"unrelated options are ignored": {map[string]any{"kafka.partitions": int32(3)}, true},
	} {
		t.Run(name, func(t *testing.T) {
			if got := topologyDelayEnabled(transport.Topology{Options: tc.options}); got != tc.want {
				t.Fatalf("topologyDelayEnabled = %v, want %v", got, tc.want)
			}
		})
	}
}

// topologyFetchOptions turns validated topology options into client options.
// kgo.Opt is opaque, so the count is what can be asserted: one option per valid
// setting and none for absent, zero, negative or wrongly typed values.
func TestTopologyFetchOptionsCountsOnlyValidSettings(t *testing.T) {
	all := map[string]any{
		"kafka.fetch_max_wait":            250 * time.Millisecond,
		"kafka.fetch_min_bytes":           int32(1024),
		"kafka.fetch_max_bytes":           int32(1 << 20),
		"kafka.fetch_max_partition_bytes": int32(2 << 20),
		"kafka.max_buffered_records":      500,
		"kafka.max_buffered_bytes":        1 << 24,
	}
	if got := len(topologyFetchOptions(transport.Topology{Options: all})); got != len(all) {
		t.Fatalf("options for a fully configured topology = %d, want %d", got, len(all))
	}
	if got := len(topologyFetchOptions(transport.Topology{})); got != 0 {
		t.Fatalf("options for an empty topology = %d, want 0", got)
	}
	for key := range all {
		for name, bad := range map[string]any{"zero": zeroOf(all[key]), "wrong type": "x"} {
			opts := map[string]any{key: bad}
			if got := len(topologyFetchOptions(transport.Topology{Options: opts})); got != 0 {
				t.Fatalf("%s=%s produced %d option(s), want 0", key, name, got)
			}
		}
	}
	// Negative durations and sizes are dropped too.
	negative := map[string]any{"kafka.fetch_max_wait": -time.Second, "kafka.fetch_max_bytes": int32(-1), "kafka.max_buffered_records": -5}
	if got := len(topologyFetchOptions(transport.Topology{Options: negative})); got != 0 {
		t.Fatalf("negative settings produced %d option(s)", got)
	}
}

func zeroOf(value any) any {
	switch value.(type) {
	case time.Duration:
		return time.Duration(0)
	case int32:
		return int32(0)
	default:
		return 0
	}
}

func TestClientFactoryAbsenceIsReported(t *testing.T) {
	tr := &kafkaTransport{}
	if _, err := tr.newConsumer(); err == nil || !strings.Contains(err.Error(), "factory is unavailable") {
		t.Fatalf("newConsumer without a factory = %v", err)
	}
	if _, err := tr.newManualConsumer(); err == nil || !strings.Contains(err.Error(), "factory is unavailable") {
		t.Fatalf("newManualConsumer without a factory = %v", err)
	}
	if _, err := tr.newReader(); err == nil || !strings.Contains(err.Error(), "factory is unavailable") {
		t.Fatalf("newReader without a factory = %v", err)
	}
}

func TestKafkaDeliveryHeartbeatIsANoOp(t *testing.T) {
	// Kafka has no per-message lease; offsets are committed on settlement.
	if err := (&kafkaDelivery{}).Heartbeat(context.Background()); err != nil {
		t.Fatalf("Heartbeat = %v", err)
	}
}

func TestRebalanceControllerRegistersAllRebalanceCallbacks(t *testing.T) {
	opts := (&rebalanceController{}).options()
	if len(opts) != 4 {
		t.Fatalf("rebalance options = %d, want blocked, assigned, revoked and lost callbacks", len(opts))
	}
}

func equalStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
