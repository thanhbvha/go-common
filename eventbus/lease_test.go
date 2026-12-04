package eventbus

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

type leaseTestDelivery struct {
	metadataDelivery
	beats  int
	failAt int
}

type panickingHeartbeatDelivery struct {
	leaseTestDelivery
	panicAt int
}

func (d *panickingHeartbeatDelivery) Heartbeat(context.Context) error {
	d.beats++
	if d.beats == d.panicAt {
		panic("heartbeat")
	}
	return nil
}

type completionRaceDelivery struct {
	metadataDelivery
	beats int
}

func (*completionRaceDelivery) HeartbeatInterval() time.Duration { return 10 * time.Millisecond }
func (d *completionRaceDelivery) Heartbeat(ctx context.Context) error {
	d.beats++
	if d.beats == 1 {
		return nil
	}
	<-ctx.Done()
	return ctx.Err()
}

func (*leaseTestDelivery) HeartbeatInterval() time.Duration { return 10 * time.Millisecond }
func (d *leaseTestDelivery) Heartbeat(context.Context) error {
	d.beats++
	if d.beats >= d.failAt {
		return transport.ErrLeaseLost
	}
	return nil
}

func TestHandlerCompletionCancellationIsNotLeaseFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newEngine(DefaultConfig(), nil, NewCodec(nil))
		defer e.cancel()
		defer e.workerCancel()
		payload, _, err := e.codec.EncodeTopology(TaskTopology, "lease", 1, 1)
		if err != nil {
			t.Fatal(err)
		}
		d := &completionRaceDelivery{metadataDelivery: metadataDelivery{message: transport.Message{Payload: payload}}}
		e.processDelivery(TaskTopology, "lease", "", func(context.Context, Job) error {
			time.Sleep(15 * time.Millisecond)
			return nil
		}, d, 0)
		if d.decision.Kind != transport.DecisionAck || d.beats != 2 {
			t.Fatalf("decision/beats = %s/%d, want ack/2", d.decision.Kind, d.beats)
		}
	})
}

func TestLeaseFailurePreventsHandlerOrCancelsExecution(t *testing.T) {
	for _, failAt := range []int{1, 2} {
		synctest.Test(t, func(t *testing.T) {
			e := newEngine(DefaultConfig(), nil, NewCodec(nil))
			defer e.cancel()
			defer e.workerCancel()
			payload, _, err := e.codec.EncodeTopology(TaskTopology, "lease", 1, 3)
			if err != nil {
				t.Fatal(err)
			}
			d := &leaseTestDelivery{metadataDelivery: metadataDelivery{message: transport.Message{Payload: payload}}, failAt: failAt}
			called := false
			e.processDelivery(TaskTopology, "lease", "", func(ctx context.Context, _ Job) error { called = true; <-ctx.Done(); return nil }, d, 0)
			if called != (failAt == 2) || d.decision.Kind != 0 || d.beats != failAt {
				t.Fatal("lease failure executed/settled stale work or ignored short cadence")
			}
		})
	}
}

func TestHeartbeatPanicPreventsSettlement(t *testing.T) {
	for _, panicAt := range []int{1, 2} {
		synctest.Test(t, func(t *testing.T) {
			e := newEngine(DefaultConfig(), nil, NewCodec(nil))
			defer e.cancel()
			defer e.workerCancel()
			payload, _, err := e.codec.EncodeTopology(TaskTopology, "lease", 1, 1)
			if err != nil {
				t.Fatal(err)
			}
			base := &panickingHeartbeatDelivery{
				leaseTestDelivery: leaseTestDelivery{metadataDelivery: metadataDelivery{message: transport.Message{Payload: payload}}},
				panicAt:           panicAt,
			}
			canceled := false
			d := withSessionFailure(base, func(error) { canceled = true })
			called := false
			e.processDelivery(TaskTopology, "lease", "", func(ctx context.Context, _ Job) error {
				called = true
				if panicAt == 2 {
					time.Sleep(15 * time.Millisecond)
					<-ctx.Done()
				}
				return nil
			}, d, 0)
			if called != (panicAt == 2) || base.decision.Kind != 0 {
				t.Fatal("heartbeat panic executed or settled stale work")
			}
			if !e.isDegraded() || !canceled {
				t.Fatal("heartbeat panic did not cancel and degrade its session")
			}
		})
	}
}

func TestSessionWrapperPreservesLeaseCapability(t *testing.T) {
	lease := &leaseTestDelivery{failAt: 10}
	wrapped := withSessionFailure(lease, func(error) {})
	got, ok := wrapped.(transport.LeaseDelivery)
	if !ok {
		t.Fatal("lease capability was stripped")
	}
	if got.HeartbeatInterval() != lease.HeartbeatInterval() {
		t.Fatalf("heartbeat interval = %v", got.HeartbeatInterval())
	}
	plain := withSessionFailure(&metadataDelivery{}, func(error) {})
	if _, ok := plain.(transport.LeaseDelivery); ok {
		t.Fatal("plain delivery gained lease capability")
	}
}

func TestLeaseDeliveryHandlerResultAfterDeadline(t *testing.T) {
	tests := []struct {
		name   string
		result func() error
		want   transport.DecisionKind
		code   string
	}{
		{"nil retries as timeout", func() error { return nil }, transport.DecisionRetry, "handler_returned_after_deadline"},
		{"skip acks", func() error { return MarkSkip("done") }, transport.DecisionAck, ""},
		{"permanent goes to DLQ", func() error { return MarkPermanent(context.Canceled) }, transport.DecisionDeadLetter, "permanent_error"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cfg := DefaultConfig()
				cfg.ProcessTimeout = 30 * time.Millisecond
				cfg.RetryPolicy = ConstantBackoff{}
				e := newEngine(cfg, nil, NewCodec(nil))
				defer e.cancel()
				defer e.workerCancel()
				payload, _, err := e.codec.EncodeTopology(TaskTopology, "lease", 1, 3)
				if err != nil {
					t.Fatal(err)
				}
				d := &leaseTestDelivery{metadataDelivery: metadataDelivery{message: transport.Message{Payload: payload}}, failAt: 1000}
				e.processDelivery(TaskTopology, "lease", "", func(ctx context.Context, _ Job) error {
					<-ctx.Done()
					return tt.result()
				}, d, 0)
				if d.decision.Kind != tt.want || (tt.want != transport.DecisionAck && d.decision.ErrorCode != tt.code) {
					t.Fatalf("decision/code = %s/%q, want %s/%q", d.decision.Kind, d.decision.ErrorCode, tt.want, tt.code)
				}
			})
		})
	}
}
