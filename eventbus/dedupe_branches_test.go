package eventbus

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// Characterization tests for the three dedupe branches of publish. They pin
// behavior that must survive merging the branches.

type recordingMetrics struct {
	noopMetrics
	mu       sync.Mutex
	enqueues []string
}

func (m *recordingMetrics) IncEnqueue(_ string, status string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.enqueues = append(m.enqueues, status)
}

func (m *recordingMetrics) statuses() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.enqueues...)
}

func openDedupeBranchBus(t *testing.T, backend transport.Transport, metrics Metrics) Bus {
	t.Helper()
	cfg := DefaultConfig()
	cfg.Metrics = metrics
	b, err := Open(cfg, WithTransport(backend))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close(context.Background()) })
	if err := b.DeclareTask("task"); err != nil {
		t.Fatal(err)
	}
	if err := b.DeclareEvent("event"); err != nil {
		t.Fatal(err)
	}
	return b
}

// withResultOnly scripts the reservation returned to the engine.
type withResultOnly struct {
	*publicationDedupeTransport
	reservation transport.PublicationReservation
	err         error
}

func (w *withResultOnly) BeginPublicationWithResult(context.Context, transport.Topology, string, string, time.Duration) (transport.PublicationReservation, error) {
	return w.reservation, w.err
}

func TestDedupeWithResultReservationStates(t *testing.T) {
	cases := []struct {
		name         string
		reservation  transport.PublicationReservation
		beginErr     error
		wantErr      error
		wantDup      bool
		wantID       string
		wantStatus   string
		wantPublish  int
		wantNoCreate bool
	}{
		{name: "published returns original id as duplicate", reservation: transport.PublicationReservation{State: transport.DedupeReservationPublished, MessageID: "orig"},
			wantDup: true, wantID: "orig", wantStatus: "duplicate"},
		{name: "published without message id is ambiguous", reservation: transport.PublicationReservation{State: transport.DedupeReservationPublished},
			wantErr: ErrDedupeAmbiguous, wantStatus: "error"},
		{name: "pending is ambiguous", reservation: transport.PublicationReservation{State: transport.DedupeReservationPending, MessageID: "x"},
			wantErr: ErrDedupeAmbiguous, wantStatus: "error"},
		{name: "unknown state is ambiguous", reservation: transport.PublicationReservation{State: transport.DedupeReservationState(99)},
			wantErr: ErrDedupeAmbiguous, wantStatus: "error"},
		{name: "begin error is wrapped", beginErr: errors.New("backend down"),
			wantErr: errors.New("never matched"), wantStatus: "error"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			backend := &withResultOnly{publicationDedupeTransport: &publicationDedupeTransport{}, reservation: tc.reservation, err: tc.beginErr}
			metrics := &recordingMetrics{}
			b := openDedupeBranchBus(t, backend, metrics)
			res, err := b.EnqueueWithResult(context.Background(), "task", 1, WithDedupeKey("k"))
			switch {
			case tc.beginErr != nil:
				if !errors.Is(err, tc.beginErr) {
					t.Fatalf("err = %v, want wrapping %v", err, tc.beginErr)
				}
			case tc.wantErr != nil:
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("err = %v, want %v", err, tc.wantErr)
				}
			case err != nil:
				t.Fatalf("unexpected error %v", err)
			}
			if res.Duplicate != tc.wantDup || res.ID != tc.wantID {
				t.Fatalf("result = %#v, want dup=%v id=%q", res, tc.wantDup, tc.wantID)
			}
			if backend.publishes != 0 {
				t.Fatalf("published %d times without an acquired reservation", backend.publishes)
			}
			if got := metrics.statuses(); len(got) != 1 || got[0] != tc.wantStatus {
				t.Fatalf("enqueue metric = %v, want [%s]", got, tc.wantStatus)
			}
		})
	}
}

type reserveTransport struct {
	benchmarkTransport
	mu         sync.Mutex
	acquire    bool
	reserveErr error
	publishErr error
	releaseErr error
	reserves   int
	releases   int
	publishes  int
	releaseCtx bool
}

func (r *reserveTransport) Reserve(context.Context, string, time.Duration) (bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.reserves++
	return r.acquire, r.reserveErr
}

func (r *reserveTransport) Release(ctx context.Context, _ string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.releases++
	_, r.releaseCtx = ctx.Deadline()
	return r.releaseErr
}

func (r *reserveTransport) Publish(context.Context, transport.Topology, transport.Message) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.publishes++
	return r.publishErr
}

// Transports that only expose the removed Reserve/Release contract get no
// dedupe: the engine never falls back to a reservation it cannot confirm.
func TestDedupeReserveReleaseOnlyTransportIsUnavailable(t *testing.T) {
	backend := &reserveTransport{acquire: true}
	b := openDedupeBranchBus(t, backend, &recordingMetrics{})
	if err := b.Enqueue(context.Background(), "task", 1, WithDedupeKey("k")); !errors.Is(err, ErrDedupeUnavailable) {
		t.Fatalf("err = %v, want ErrDedupeUnavailable", err)
	}
	if backend.publishes != 0 || backend.reserves != 0 {
		t.Fatalf("publishes=%d reserves=%d, want no I/O", backend.publishes, backend.reserves)
	}
}

func TestDedupeWithoutAnyDeduperIsUnavailable(t *testing.T) {
	backend := &benchmarkTransport{}
	b := openDedupeBranchBus(t, backend, &recordingMetrics{})
	if err := b.Enqueue(context.Background(), "task", 1, WithDedupeKey("k")); !errors.Is(err, ErrDedupeUnavailable) {
		t.Fatalf("err = %v, want ErrDedupeUnavailable", err)
	}
	if backend.published.Load() != 0 {
		t.Fatal("published without dedupe support")
	}
}

// cancelOnPublish cancels the caller context while the publish is in flight
// and records whether the abort still received a live context.
type cancelOnPublish struct {
	*publicationDedupeTransport
	cancel      context.CancelFunc
	abortCalled bool
	abortErr    error
}

func (c *cancelOnPublish) Publish(context.Context, transport.Topology, transport.Message) error {
	c.cancel()
	return context.Canceled
}

func (c *cancelOnPublish) AbortPublication(ctx context.Context, topo transport.Topology, key, id string) error {
	c.abortCalled = true
	c.abortErr = ctx.Err()
	return c.publicationDedupeTransport.AbortPublication(ctx, topo, key, id)
}

func TestDedupeAbortSurvivesCallerCancellation(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	backend := &cancelOnPublish{publicationDedupeTransport: &publicationDedupeTransport{}, cancel: cancel}
	b := openDedupeBranchBus(t, backend, &recordingMetrics{})
	err := b.Enqueue(ctx, "task", 1, WithDedupeKey("k"))
	if !errors.Is(err, context.Canceled) || errors.Is(err, ErrDedupeAmbiguous) {
		t.Fatalf("err = %v, want a clean context.Canceled", err)
	}
	if !backend.abortCalled || backend.abortErr != nil {
		t.Fatalf("abort called=%v ctxErr=%v, want a live context", backend.abortCalled, backend.abortErr)
	}
}
