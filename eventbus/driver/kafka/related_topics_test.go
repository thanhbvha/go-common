package kafka

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
)

// Provisioning must wait for delay and private topics to exist with the exact
// partition count and a live leader before consumers start; a wrong count is a
// hard error, because key-to-partition mapping would break ordering.

type metadataErrAdmin struct {
	fakeKafkaAdmin
	err error
}

func (a *metadataErrAdmin) Metadata(context.Context, ...string) (kadm.Metadata, error) {
	return kadm.Metadata{}, a.err
}

// leaderAdmin builds fresh metadata on every call so a test can change the
// leader while another goroutine polls, without sharing a mutable map.
type leaderAdmin struct {
	fakeKafkaAdmin
	mu     sync.Mutex
	leader int32
}

func (a *leaderAdmin) Metadata(context.Context, ...string) (kadm.Metadata, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	metadata := kafkaAdminMetadata([]string{"related"}, 1, 1)
	partition := metadata.Topics["related"].Partitions[0]
	partition.Leader = a.leader
	metadata.Topics["related"].Partitions[0] = partition
	return metadata, nil
}

func (a *leaderAdmin) elect(leader int32) {
	a.mu.Lock()
	a.leader = leader
	a.mu.Unlock()
}

func relatedTransport(metadata kadm.Metadata) *kafkaTransport {
	return &kafkaTransport{adm: &fakeKafkaAdmin{metadata: metadata}}
}

func TestRelatedTopicPartitionsReadyOutcomes(t *testing.T) {
	topics := []string{"related"}
	for _, tc := range []struct {
		name      string
		metadata  func() kadm.Metadata
		expected  int32
		wantReady bool
		wantErr   string // substring; empty means no error
	}{
		{
			name:      "healthy topic with the expected partitions",
			metadata:  func() kadm.Metadata { return kafkaAdminMetadata(topics, 3, 1) },
			expected:  3,
			wantReady: true,
		},
		{
			name:     "missing topic is not an error yet",
			metadata: func() kadm.Metadata { return kadm.Metadata{Topics: kadm.TopicDetails{}} },
			expected: 1,
		},
		{
			name: "unknown topic error means still being created",
			metadata: func() kadm.Metadata {
				m := kafkaAdminMetadata(topics, 1, 1)
				d := m.Topics["related"]
				d.Err = kerr.UnknownTopicOrPartition
				m.Topics["related"] = d
				return m
			},
			expected: 1,
		},
		{
			name: "leader not available means retry",
			metadata: func() kadm.Metadata {
				m := kafkaAdminMetadata(topics, 1, 1)
				d := m.Topics["related"]
				d.Err = kerr.LeaderNotAvailable
				m.Topics["related"] = d
				return m
			},
			expected: 1,
		},
		{
			name: "other topic error is fatal",
			metadata: func() kadm.Metadata {
				m := kafkaAdminMetadata(topics, 1, 1)
				d := m.Topics["related"]
				d.Err = kerr.TopicAuthorizationFailed
				m.Topics["related"] = d
				return m
			},
			expected: 1,
			wantErr:  `inspect related topic "related"`,
		},
		{
			name:     "wrong partition count is a hard mismatch",
			metadata: func() kadm.Metadata { return kafkaAdminMetadata(topics, 2, 1) },
			expected: 3,
			wantErr:  "",
		},
		{
			name: "partition still unknown means retry",
			metadata: func() kadm.Metadata {
				m := kafkaAdminMetadata(topics, 1, 1)
				p := m.Topics["related"].Partitions[0]
				p.Err = kerr.UnknownTopicOrPartition
				m.Topics["related"].Partitions[0] = p
				return m
			},
			expected: 1,
		},
		{
			name: "partition leader unavailable means retry",
			metadata: func() kadm.Metadata {
				m := kafkaAdminMetadata(topics, 1, 1)
				p := m.Topics["related"].Partitions[0]
				p.Err = kerr.LeaderNotAvailable
				m.Topics["related"].Partitions[0] = p
				return m
			},
			expected: 1,
		},
		{
			name: "other partition error is fatal",
			metadata: func() kadm.Metadata {
				m := kafkaAdminMetadata(topics, 1, 1)
				p := m.Topics["related"].Partitions[0]
				p.Err = kerr.NotLeaderForPartition
				m.Topics["related"].Partitions[0] = p
				return m
			},
			expected: 1,
			wantErr:  "partition 0",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ready, err := relatedTransport(tc.metadata()).relatedTopicPartitionsReady(context.Background(), topics, tc.expected)
			if tc.name == "wrong partition count is a hard mismatch" {
				var mismatch *topicPartitionMismatchError
				if !errors.As(err, &mismatch) || ready {
					t.Fatalf("ready=%v err=%v, want a *topicPartitionMismatchError", ready, err)
				}
				if mismatch.topic != "related" || mismatch.got != 2 || mismatch.want != 3 {
					t.Fatalf("mismatch = %+v", mismatch)
				}
				if !strings.Contains(mismatch.Error(), "related") {
					t.Fatalf("message %q lacks the topic", mismatch.Error())
				}
				return
			}
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) || ready {
					t.Fatalf("ready=%v err=%v, want an error containing %q", ready, err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if ready != tc.wantReady {
				t.Fatalf("ready = %v, want %v", ready, tc.wantReady)
			}
		})
	}
}

func TestRelatedTopicPartitionsReadyReportsMetadataFailure(t *testing.T) {
	cause := errors.New("broker unreachable")
	tr := &kafkaTransport{adm: &metadataErrAdmin{err: cause}}
	ready, err := tr.relatedTopicPartitionsReady(context.Background(), []string{"related"}, 1)
	if ready || !errors.Is(err, cause) || !strings.Contains(err.Error(), "inspect related topics") {
		t.Fatalf("ready=%v err=%v, want the wrapped metadata failure", ready, err)
	}
}

func TestValidateRelatedTopicPartitionsStopsOnHardErrors(t *testing.T) {
	tr := relatedTransport(kafkaAdminMetadata([]string{"related"}, 2, 1))
	err := tr.validateRelatedTopicPartitions(context.Background(), []string{"related"}, 3)
	var mismatch *topicPartitionMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("err = %v, want a partition mismatch without waiting", err)
	}
}

func TestValidateRelatedTopicPartitionsWaitsThenSucceeds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		admin := &leaderAdmin{leader: -1} // no leader yet
		tr := &kafkaTransport{adm: admin}

		done := make(chan error, 1)
		go func() { done <- tr.validateRelatedTopicPartitions(context.Background(), []string{"related"}, 1) }()
		synctest.Wait()
		select {
		case err := <-done:
			t.Fatalf("returned %v while the topic had no leader", err)
		default:
		}

		// A leader is elected; the next poll after the backoff must succeed.
		admin.elect(0)
		time.Sleep(time.Second)
		synctest.Wait()
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("err = %v after the leader appeared", err)
			}
		default:
			t.Fatal("did not return after the leader appeared")
		}
	})
}

func TestValidateRelatedTopicPartitionsHonorsContextCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tr := relatedTransport(kadm.Metadata{Topics: kadm.TopicDetails{}}) // never appears
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- tr.validateRelatedTopicPartitions(ctx, []string{"related"}, 1) }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) || !strings.Contains(err.Error(), "wait for related topic metadata") {
				t.Fatalf("err = %v, want a wrapped context.Canceled", err)
			}
		default:
			t.Fatal("did not return after cancellation")
		}
	})
}
