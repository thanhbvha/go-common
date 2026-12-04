package kafka

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

// DLQ record IDs are "<partition>:<offset>". They come from an operator calling
// Requeue, so they are untrusted input: a malformed or negative ID must be
// rejected before it is turned into a partition and offset to read from.

func TestKafkaDLQIDRoundTrips(t *testing.T) {
	for _, tc := range []struct {
		partition int32
		offset    int64
		id        string
	}{
		{0, 0, "0:0"},
		{3, 42, "3:42"},
		{math.MaxInt32, math.MaxInt64, "2147483647:9223372036854775807"},
	} {
		if got := kafkaDLQID(tc.partition, tc.offset); got != tc.id {
			t.Fatalf("kafkaDLQID(%d,%d) = %q, want %q", tc.partition, tc.offset, got, tc.id)
		}
		partition, offset, err := parseKafkaDLQID(tc.id)
		if err != nil || partition != tc.partition || offset != tc.offset {
			t.Fatalf("parseKafkaDLQID(%q) = %d,%d,%v", tc.id, partition, offset, err)
		}
	}
}

func TestParseKafkaDLQIDRejectsMalformedIDs(t *testing.T) {
	for _, id := range []string{
		"",
		"7",                     // no separator
		":",                     // both parts empty
		"1:",                    // empty offset
		":1",                    // empty partition
		"a:1",                   // non-numeric partition
		"1:b",                   // non-numeric offset
		"-1:5",                  // negative partition
		"1:-5",                  // negative offset
		"2147483648:1",          // partition overflows int32
		"1:9223372036854775808", // offset overflows int64
		" 1:1",                  // surrounding whitespace is not trimmed
		"1:1 ",
		"0x1:1", // base prefixes are not accepted
		"1:2:3", // extra separator leaves a non-numeric offset
	} {
		partition, offset, err := parseKafkaDLQID(id)
		if err == nil {
			t.Fatalf("parseKafkaDLQID(%q) = %d,%d, want an error", id, partition, offset)
		}
		if partition != 0 || offset != 0 {
			t.Fatalf("parseKafkaDLQID(%q) leaked values %d,%d together with an error", id, partition, offset)
		}
	}
}

// The error message is a fixed string: untrusted operator input must never be
// echoed into logs or API responses.
func TestParseKafkaDLQIDErrorDoesNotEchoInput(t *testing.T) {
	const secret = "tenant-secret-value"
	_, _, err := parseKafkaDLQID(secret + ":" + secret)
	if err == nil {
		t.Fatal("malformed ID accepted")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error %q echoes the untrusted ID", err)
	}
}

// strconv accepts an explicit '+' sign. This pins that behaviour so a change in
// the parser is a conscious decision, not a surprise.
func TestParseKafkaDLQIDAcceptsExplicitPlusSign(t *testing.T) {
	partition, offset, err := parseKafkaDLQID("+1:+2")
	if err != nil || partition != 1 || offset != 2 {
		t.Fatalf("parseKafkaDLQID(+1:+2) = %d,%d,%v", partition, offset, err)
	}
}

func TestRelatedTopicReplicationReadyOutcomes(t *testing.T) {
	topics := []string{"related"}
	healthy := func() kadm.Metadata { return kafkaAdminMetadata(topics, 2, 3) }
	withTopicErr := func(err error) func() kadm.Metadata {
		return func() kadm.Metadata {
			m := healthy()
			d := m.Topics["related"]
			d.Err = err
			m.Topics["related"] = d
			return m
		}
	}
	withPartition := func(mutate func(*kadm.PartitionDetail)) func() kadm.Metadata {
		return func() kadm.Metadata {
			m := healthy()
			p := m.Topics["related"].Partitions[0]
			mutate(&p)
			m.Topics["related"].Partitions[0] = p
			return m
		}
	}
	for _, tc := range []struct {
		name      string
		metadata  func() kadm.Metadata
		wantReady bool
		wantErr   string
	}{
		{"every partition has the wanted replicas", healthy, true, ""},
		{"missing topic means retry", func() kadm.Metadata { return kadm.Metadata{Topics: kadm.TopicDetails{}} }, false, ""},
		{"leader transition on the topic means retry", withTopicErr(kerr.LeaderNotAvailable), false, ""},
		{"other topic error is fatal", withTopicErr(kerr.TopicAuthorizationFailed), false, `inspect related topic "related"`},
		{"leader transition on a partition means retry", withPartition(func(p *kadm.PartitionDetail) { p.Err = kerr.LeaderNotAvailable }), false, ""},
		{"no leader yet means retry", withPartition(func(p *kadm.PartitionDetail) { p.Leader = -1 }), false, ""},
		{"not-leader on a partition is a transition, so retry", withPartition(func(p *kadm.PartitionDetail) { p.Err = kerr.NotLeaderForPartition }), false, ""},
		{"other partition error is fatal", withPartition(func(p *kadm.PartitionDetail) { p.Err = kerr.TopicAuthorizationFailed }), false, "partition 0"},
		{"wrong replica count is a hard error", withPartition(func(p *kadm.PartitionDetail) { p.Replicas = p.Replicas[:1] }), false, "replication factor is 1, want 3"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tr := relatedTransport(tc.metadata())
			ready, err := tr.relatedTopicReplicationReady(context.Background(), topics, 3)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) || ready {
					t.Fatalf("ready=%v err=%v, want an error containing %q", ready, err, tc.wantErr)
				}
				return
			}
			if err != nil || ready != tc.wantReady {
				t.Fatalf("ready=%v err=%v, want ready=%v and no error", ready, err, tc.wantReady)
			}
		})
	}
}

func TestRelatedTopicReplicationReadyMetadataFailures(t *testing.T) {
	// A leader transition on the metadata request itself is retried, any other
	// failure is reported with its cause.
	transition := &kafkaTransport{adm: &metadataErrAdmin{err: kerr.LeaderNotAvailable}}
	if ready, err := transition.relatedTopicReplicationReady(context.Background(), []string{"t"}, 1); ready || err != nil {
		t.Fatalf("leader transition: ready=%v err=%v, want not ready and no error", ready, err)
	}
	cause := errors.New("broker unreachable")
	failing := &kafkaTransport{adm: &metadataErrAdmin{err: cause}}
	ready, err := failing.relatedTopicReplicationReady(context.Background(), []string{"t"}, 1)
	if ready || !errors.Is(err, cause) || !strings.Contains(err.Error(), "inspect related topic replication") {
		t.Fatalf("ready=%v err=%v, want the wrapped failure", ready, err)
	}
}
