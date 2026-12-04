package nats

import (
	"math"
	"strings"
	"testing"
	"time"

	gonats "github.com/nats-io/nats.go"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// Stream and consumer configs are reconciled against live broker resources, so
// a changed default silently rewrites production streams. Values are pinned.
func TestDesiredStreamConfigDefaultsAndOptions(t *testing.T) {
	tr := &natsTransport{}
	topo := pinnedTopology()
	name := tr.streamName(topo)

	got := tr.desiredStreamConfig(topo, name)
	if got.Name != name || len(got.Subjects) != 1 || got.Subjects[0] != name ||
		got.Storage != gonats.FileStorage || got.Replicas != 1 || got.Retention != gonats.LimitsPolicy ||
		got.Duplicates != 2*time.Minute || got.MaxAge != 0 {
		t.Fatalf("default stream config = %+v", got)
	}

	topo.Options = map[string]any{
		"nats.maxage": 48 * time.Hour, "nats.replicas": 3,
		"nats.retention": gonats.WorkQueuePolicy, "nats.duplicate_window": 10 * time.Minute,
	}
	got = tr.desiredStreamConfig(topo, name)
	if got.MaxAge != 48*time.Hour || got.Replicas != 3 || got.Retention != gonats.WorkQueuePolicy || got.Duplicates != 10*time.Minute {
		t.Fatalf("configured stream config = %+v", got)
	}
}

func TestDesiredConsumerConfigAndTiming(t *testing.T) {
	tr := &natsTransport{}
	sub := transport.Subscription{Topology: pinnedTopology(), Group: "g"}

	got, err := tr.desiredConsumerConfig(sub)
	if err != nil {
		t.Fatal(err)
	}
	if got.Durable != tr.consumerName(sub) || got.AckPolicy != gonats.AckExplicitPolicy ||
		got.AckWait != 5*time.Minute || got.MaxAckPending != 30 || got.FilterSubject != tr.broadcastSubject(sub.Topology) {
		t.Fatalf("default consumer config = %+v", got)
	}

	sub.Topology.Options = map[string]any{"nats.ack_wait": 90 * time.Second}
	sub.Concurrency, sub.Prefetch = 4, 6
	got, err = tr.desiredConsumerConfig(sub)
	if err != nil || got.AckWait != 90*time.Second || got.MaxAckPending != 10 {
		t.Fatalf("configured consumer config = %+v, %v", got, err)
	}

	sub.Concurrency = -1
	if _, err := tr.desiredConsumerConfig(sub); err == nil {
		t.Fatal("negative capacity must be rejected before reconciling a consumer")
	}

	if got := heartbeatInterval(90 * time.Second); got != 30*time.Second {
		t.Fatalf("heartbeat = %v, want a third of ack wait", got)
	}
	if got := heartbeatInterval(2 * time.Nanosecond); got != 2*time.Nanosecond {
		t.Fatalf("heartbeat for a tiny ack wait = %v, want the ack wait itself", got)
	}
	if got := tr.subscriberLaneLeaseDuration(); got != 30*time.Second {
		t.Fatalf("default lane lease = %v", got)
	}
	tr.laneLeaseDuration = time.Second
	if got := tr.subscriberLaneLeaseDuration(); got != time.Second {
		t.Fatalf("overridden lane lease = %v", got)
	}
}

// Delay keys are persisted in the KV bucket; the scheduler on another version
// finds records only by these exact shapes. Literals are pinned.
func TestDelayKeysSlotsAndDefaults(t *testing.T) {
	if got := delaySlot(time.Unix(1700000000, 999_000_000)); got != 1700000000 {
		t.Fatalf("slot = %d, want the unix second", got)
	}
	if got, want := delayKey(7, 1234, "id"), "v2.00000000000000000007.00000000000000001234.id"; got != want {
		t.Fatalf("legacy key = %q, want %q", got, want)
	}
	if got, want := delaySlotPattern(7), "v2.00000000000000000007.>"; got != want {
		t.Fatalf("legacy pattern = %q, want %q", got, want)
	}

	legacy := transport.Topology{Namespace: "n", JobType: "j"}
	indexed := transport.Topology{Namespace: "n", JobType: "j", Options: map[string]any{natsDelayLayoutOption: natsDelayIndexedV3}}
	if delayLayoutIndexed(legacy) || !delayLayoutIndexed(indexed) {
		t.Fatal("indexed layout must be enabled only by the exact marker")
	}
	if delayLayoutIndexed(transport.Topology{Options: map[string]any{natsDelayLayoutOption: "indexed-v4"}}) {
		t.Fatal("an unknown layout value must not enable the indexed layout")
	}
	if got, want := delaySlotPatternFor(legacy, 7), "v2.00000000000000000007.>"; got != want {
		t.Fatalf("legacy topology pattern = %q, want %q", got, want)
	}
	if got, want := delaySlotPatternFor(indexed, 7), "v3.00000000000000000007.>"; got != want {
		t.Fatalf("indexed topology pattern = %q, want %q", got, want)
	}

	if delayBatchSize(legacy) != 100 || delayLease(legacy) != 30*time.Second {
		t.Fatalf("delay defaults = %d, %v", delayBatchSize(legacy), delayLease(legacy))
	}
	tuned := transport.Topology{Options: map[string]any{"nats.delay_batch_size": 25, "nats.delay_lease": 5 * time.Second}}
	if delayBatchSize(tuned) != 25 || delayLease(tuned) != 5*time.Second {
		t.Fatalf("delay options = %d, %v", delayBatchSize(tuned), delayLease(tuned))
	}
}

// The transfer ID is the broker-side dedupe key for retry/DLQ publishes: a
// different value on restart would publish the same transfer twice. The literal
// is sha256("delete:s:c:7") computed outside Go.
func TestStableTransferIDIsPinned(t *testing.T) {
	const want = "delete-2479b99b82feb3bbe377b1722b45f9204852c3735e8f8057f314e898a2b04943"
	if got := stableTransferID("delete", "s:c:7"); got != want {
		t.Fatalf("transfer id = %q, want %q", got, want)
	}
	if stableTransferID("retry", "s:c:7") == stableTransferID("dlq", "s:c:7") {
		t.Fatal("different transfer kinds must not share an id")
	}
}

func TestNATSCountsRejectOverflow(t *testing.T) {
	if got, err := checkedNATSCount("pending", 42); err != nil || got != 42 {
		t.Fatalf("count = %d, %v", got, err)
	}
	if _, err := checkedNATSCount("pending", math.MaxInt64+1); err == nil {
		t.Fatal("a count above MaxInt64 must be rejected, not wrapped negative")
	}

	var total int64
	for _, v := range []uint64{3, 4} {
		if err := addNATSCount(&total, v); err != nil {
			t.Fatal(err)
		}
	}
	if total != 7 {
		t.Fatalf("total = %d, want 7", total)
	}
	total = math.MaxInt64 - 1
	if err := addNATSCount(&total, 2); err == nil || total != math.MaxInt64-1 {
		t.Fatalf("overflowing sum: err = %v, total = %d (must be left unchanged)", err, total)
	}
}

func TestDeadLetterRecordRoundTripAndLimits(t *testing.T) {
	fixed := time.UnixMilli(1700000000123)
	d := &natsDelivery{transport: &natsTransport{now: func() time.Time { return fixed }}, nmsg: &gonats.Msg{}}
	msg := transport.Message{ID: "m1", Payload: []byte(`{"a":1}`), OrderingKey: "k"}

	raw, err := d.deadLetterRecord(msg, transport.Decision{Kind: transport.DecisionDeadLetter, Reason: "permanent_error", ErrorCode: "boom", Attempts: 3})
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeDLQRecord(&gonats.RawStreamMsg{Sequence: 9, Data: raw})
	if err != nil {
		t.Fatal(err)
	}
	// A zero FailedAt falls back to the transport clock; the unbound message has no stream metadata.
	if got.ID != "9" || got.Message.ID != "m1" || got.Attempts != 3 || !got.FailedAt.Equal(fixed) || got.Source != "" {
		t.Fatalf("decoded = %+v", got)
	}

	if _, err := d.deadLetterRecord(transport.Message{}, transport.Decision{}); err == nil {
		t.Fatal("an empty payload must not become a DLQ record")
	}
	huge := transport.Message{Payload: []byte(`"` + strings.Repeat("x", transport.MaxEncodedDLQRecordBytes) + `"`)}
	if _, err := d.deadLetterRecord(huge, transport.Decision{}); err == nil {
		t.Fatal("a record above the encoded size limit must be rejected")
	}
}

func TestDecodeDLQRecordRejectsInvalid(t *testing.T) {
	for name, data := range map[string]string{
		"not json":      `x`,
		"wrong version": `{"v":2,"message":{"Payload":"eA=="},"attempts":1,"failed_at":1}`,
		"no payload":    `{"v":1,"message":{},"attempts":1,"failed_at":1}`,
		"negative try":  `{"v":1,"message":{"Payload":"eA=="},"attempts":-1,"failed_at":1}`,
		"negative time": `{"v":1,"message":{"Payload":"eA=="},"attempts":1,"failed_at":-1}`,
	} {
		if _, err := decodeDLQRecord(&gonats.RawStreamMsg{Sequence: 1, Data: []byte(data)}); err == nil {
			t.Errorf("%s: expected an error", name)
		}
	}
}
