package kafka

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
	commonkafka "github.com/thanhbvha/go-common/v2/kafka"
	"github.com/twmb/franz-go/pkg/kadm"
)

// The DLQ admin cursor records how far an operator has scanned. A cursor that
// is committed without proof of lease ownership could let two admin sessions
// skip or repeat dead letters, so ownership is checked before the commit.

func dlqCursorTopology() transport.Topology {
	return transport.Topology{Namespace: "admin", JobType: "cursor", Kind: transport.TaskTopology}
}

func TestCommitDLQCursorSkipsEmptyOffsets(t *testing.T) {
	admin := &fakeKafkaAdmin{}
	backend := &kafkaTransport{adm: admin}
	lease := newLocalDLQAdminLease(context.Background())
	if err := backend.commitDLQCursor(context.Background(), dlqCursorTopology(), lease, 1, kadm.Offsets{}); err != nil {
		t.Fatalf("empty commit = %v", err)
	}
	if len(admin.commits) != 0 {
		t.Fatalf("committed %v for no offsets", admin.commits)
	}
}

func TestCommitDLQCursorWritesToTheAdminGroup(t *testing.T) {
	topo := dlqCursorTopology()
	admin := &fakeKafkaAdmin{}
	backend := &kafkaTransport{adm: admin}
	lease := newLocalDLQAdminLease(context.Background())
	topic := backend.dlqTopic(topo)
	offsets := kadm.Offsets{topic: {0: {Topic: topic, Partition: 0, At: 42, LeaderEpoch: -1}}}

	if err := backend.commitDLQCursor(context.Background(), topo, lease, lease.generation, offsets); err != nil {
		t.Fatal(err)
	}
	group := backend.dlqAdminGroup(topo)
	if group != topo.Name()+"-dlq-admin" {
		t.Fatalf("admin group = %q", group)
	}
	if got := admin.commits[group][topic][0]; got != 42 {
		t.Fatalf("committed offset = %d under group %q, want 42; commits = %v", got, group, admin.commits)
	}
}

func TestCommitDLQCursorRefusesWithoutOwnership(t *testing.T) {
	topo := dlqCursorTopology()
	admin := &fakeKafkaAdmin{}
	backend := &kafkaTransport{adm: admin}
	lease := newLocalDLQAdminLease(context.Background())
	topic := backend.dlqTopic(topo)
	offsets := kadm.Offsets{topic: {0: {Topic: topic, Partition: 0, At: 7}}}

	// A stale generation means another session took over the lease.
	if err := backend.commitDLQCursor(context.Background(), topo, lease, lease.generation+1, offsets); !errors.Is(err, errKafkaDLQAdminLeaseLost) {
		t.Fatalf("stale generation = %v, want lease lost", err)
	}
	if len(admin.commits) != 0 {
		t.Fatalf("committed %v without ownership", admin.commits)
	}

	// A cancelled lease context must stop the commit too.
	ctx, cancel := context.WithCancel(context.Background())
	cancelled := newLocalDLQAdminLease(ctx)
	cancel()
	if err := backend.commitDLQCursor(context.Background(), topo, cancelled, cancelled.generation, offsets); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled lease = %v, want context.Canceled", err)
	}
	if len(admin.commits) != 0 {
		t.Fatalf("committed %v on a cancelled lease", admin.commits)
	}
}

func TestCommitDLQCursorReportsBrokerFailures(t *testing.T) {
	topo := dlqCursorTopology()
	backend := &kafkaTransport{}
	topic := backend.dlqTopic(topo)
	offsets := kadm.Offsets{topic: {0: {Topic: topic, Partition: 0, At: 1}}}
	lease := newLocalDLQAdminLease(context.Background())

	cause := errors.New("coordinator unavailable")
	backend.adm = &fakeKafkaAdmin{commitErr: cause}
	if err := backend.commitDLQCursor(context.Background(), topo, lease, lease.generation, offsets); !errors.Is(err, cause) || !strings.Contains(err.Error(), "commit DLQ admin cursor") {
		t.Fatalf("err = %v, want the wrapped commit failure", err)
	}

	backend.adm = &partitionErrAdmin{err: errors.New("offset commit rejected")}
	if err := backend.commitDLQCursor(context.Background(), topo, lease, lease.generation, offsets); err == nil || !strings.Contains(err.Error(), "offset commit rejected") {
		t.Fatalf("err = %v, want the per-partition error", err)
	}
}

// partitionErrAdmin accepts the commit call but reports a per-partition error,
// which kadm surfaces through OffsetResponses.Error rather than the call result.
type partitionErrAdmin struct {
	fakeKafkaAdmin
	err error
}

func (a *partitionErrAdmin) CommitOffsets(_ context.Context, _ string, offsets kadm.Offsets) (kadm.OffsetResponses, error) {
	responses := make(kadm.OffsetResponses)
	for topic, partitions := range offsets {
		responses[topic] = make(map[int32]kadm.OffsetResponse)
		for partition, offset := range partitions {
			responses[topic][partition] = kadm.OffsetResponse{Offset: offset, Err: a.err}
		}
	}
	return responses, nil
}

func TestNewWithClientRejectsMissingClients(t *testing.T) {
	if _, err := NewWithClient(nil); err == nil || !strings.Contains(err.Error(), "client is nil") {
		t.Fatalf("nil client = %v", err)
	}
	// A wrapper that was never connected has no native client to build on.
	if _, err := NewWithClient(&commonkafka.Client{}); err == nil || !strings.Contains(err.Error(), "not connected") {
		t.Fatalf("unconnected client = %v", err)
	}
}
