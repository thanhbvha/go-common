//go:build integration

package nats

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	gonats "github.com/nats-io/nats.go"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func TestDedupeIsTopologyScopedAndHonorsPerReservationTTL(t *testing.T) {
	s, js := provisioningJetStream(t)
	defer s.Shutdown()
	backend := New(js).(*natsTransport)
	t.Cleanup(func() { _ = backend.Close(context.Background()) })
	ctx := context.Background()
	topologies := []transport.Topology{
		{Namespace: "one", JobType: "job"},
		{Namespace: "two", JobType: "job"},
		{Namespace: "one", JobType: "other"},
		targetedEventTopology("one", "job"),
	}
	for _, topo := range topologies {
		if err := backend.EnsureTopology(ctx, topo); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Unix(1_700_000_000, 0)
	backend.now = func() time.Time { return now }
	begin := func(topo transport.Topology, owner string, ttl time.Duration) transport.DedupeReservationState {
		t.Helper()
		reservation, err := backend.BeginPublicationWithResult(ctx, topo, "same", owner, ttl)
		if err != nil {
			t.Fatalf("begin %s for %+v: %v", owner, topo, err)
		}
		return reservation.State
	}
	for index, topo := range topologies {
		if state := begin(topo, fmt.Sprintf("a-%d", index), time.Second); state != transport.DedupeReservationAcquired {
			t.Fatalf("first reservation for %+v = %d", topo, state)
		}
		if state := begin(topo, fmt.Sprintf("b-%d", index), time.Minute); state == transport.DedupeReservationAcquired {
			t.Fatalf("duplicate reservation for %+v acquired", topo)
		}
	}
	now = now.Add(time.Second)
	for index, topo := range topologies {
		if state := begin(topo, fmt.Sprintf("c-%d", index), 5*time.Minute); state != transport.DedupeReservationAcquired {
			t.Fatalf("expired reservation for %+v = %d", topo, state)
		}
	}
	if err := backend.AbortPublication(ctx, topologies[0], "same", "c-0"); err != nil {
		t.Fatal(err)
	}
	if state := begin(topologies[0], "d-0", time.Minute); state != transport.DedupeReservationAcquired {
		t.Fatalf("aborted reservation = %d", state)
	}
}

func TestExpiredDedupeReservationHasSingleCASWinner(t *testing.T) {
	s, js := provisioningJetStream(t)
	defer s.Shutdown()
	backend := New(js).(*natsTransport)
	ctx := context.Background()
	topo := transport.Topology{Namespace: "cas", JobType: "job"}
	if err := backend.EnsureTopology(ctx, topo); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1_700_000_000, 0)
	backend.now = func() time.Time { return now }
	if reservation, err := backend.BeginPublicationWithResult(ctx, topo, "same", "initial", time.Second); err != nil || reservation.State != transport.DedupeReservationAcquired {
		t.Fatal("initial reservation failed")
	}
	now = now.Add(time.Second)

	const contenders = 16
	results := make(chan bool, contenders)
	errs := make(chan error, contenders)
	var wg sync.WaitGroup
	for index := range contenders {
		wg.Add(1)
		go func() {
			defer wg.Done()
			reservation, err := backend.BeginPublicationWithResult(ctx, topo, "same", fmt.Sprintf("contender-%d", index), time.Minute)
			results <- reservation.State == transport.DedupeReservationAcquired
			errs <- err
		}()
	}
	wg.Wait()
	close(results)
	close(errs)
	winners := 0
	for ok := range results {
		if ok {
			winners++
		}
	}
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if winners != 1 {
		t.Fatalf("CAS winners = %d, want 1", winners)
	}
}

func TestDedupeDistinguishesCorruptionAndInfrastructureFailureFromDuplicate(t *testing.T) {
	s := RunServerOnPort(t, server.RANDOM_PORT)
	defer s.Shutdown()
	nc, err := gonats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	backend := New(js).(*natsTransport)
	ctx := context.Background()
	topo := transport.Topology{Namespace: "errors", JobType: "job"}
	if err := backend.EnsureTopology(ctx, topo); err != nil {
		t.Fatal(err)
	}
	kv, err := js.KeyValue(dedupeBucket)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := kv.Put(dedupeStorageKey(&topo, "corrupt"), []byte("not-a-timestamp")); err != nil {
		t.Fatal(err)
	}
	if reservation, err := backend.BeginPublicationWithResult(ctx, topo, "corrupt", "owner", time.Minute); err == nil || reservation.State == transport.DedupeReservationAcquired {
		t.Fatalf("corrupt reservation = %+v, %v; want infrastructure/data error", reservation, err)
	}
	nc.Close()
	if reservation, err := backend.BeginPublicationWithResult(ctx, topo, "unavailable", "owner", time.Minute); err == nil || reservation.State == transport.DedupeReservationAcquired {
		t.Fatalf("closed connection reservation = %+v, %v; want infrastructure error", reservation, err)
	}
}

func TestPublicationDedupeRequiresConfirmedState(t *testing.T) {
	s := RunServerOnPort(t, server.RANDOM_PORT)
	defer s.Shutdown()
	nc, err := gonats.Connect(s.ClientURL())
	if err != nil {
		t.Fatal(err)
	}
	defer nc.Close()
	js, err := nc.JetStream()
	if err != nil {
		t.Fatal(err)
	}
	backend := New(js).(*natsTransport)
	ctx := context.Background()
	topo := transport.Topology{Namespace: "dedupe-state", JobType: "job"}
	if err := backend.EnsureTopology(ctx, topo); err != nil {
		t.Fatal(err)
	}
	defer backend.Close(context.Background())

	reservation, err := backend.BeginPublicationWithResult(ctx, topo, "same", "owner-1", time.Minute)
	state := reservation.State
	if err != nil || state != transport.DedupeReservationAcquired {
		t.Fatalf("begin = %d, %v", state, err)
	}
	reservation, err = backend.BeginPublicationWithResult(ctx, topo, "same", "owner-2", time.Minute)
	state = reservation.State
	if err != nil || state != transport.DedupeReservationPending {
		t.Fatalf("pending = %d, %v", state, err)
	}
	if err := backend.AbortPublication(ctx, topo, "same", "owner-2"); !errors.Is(err, transport.ErrDedupeAmbiguous) {
		t.Fatalf("wrong-owner abort = %v", err)
	}
	if err := backend.ConfirmPublication(ctx, topo, "same", "owner-1"); err != nil {
		t.Fatal(err)
	}
	reservation, err = backend.BeginPublicationWithResult(ctx, topo, "same", "owner-3", time.Minute)
	state = reservation.State
	if err != nil || state != transport.DedupeReservationPublished {
		t.Fatalf("published = %d, %v", state, err)
	}
}
