package memory

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/websocket/routing"
	"github.com/thanhbvha/go-common/v2/websocket/routing/contracttest"
)

func TestContract(t *testing.T) {
	contracttest.Run(t, func(t *testing.T) (routing.SessionRegistry, func() routing.DeliveryTransport) {
		bus := NewBus()
		return NewRegistry(), func() routing.DeliveryTransport { return NewTransport(bus, "test") }
	})
}

func TestLeaseExpiryCapacityAndFencing(t *testing.T) {
	ctx := context.Background()
	clock := time.Now()
	r := NewRegistry(WithMaxSessionsPerUser(1))
	r.now = func() time.Time { return clock }
	loc := func(session, gen string) routing.Location {
		return routing.Location{TenantID: "t", UserID: "u", SessionID: session, NodeID: "n", Generation: gen}
	}

	a, err := r.Register(ctx, loc("a", "g1"), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err = r.JoinRoom(ctx, a, "room", time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err = r.Register(ctx, loc("b", "g1"), time.Second); !errors.Is(err, routing.ErrCapacity) {
		t.Fatalf("capacity: %v", err)
	}
	// Replacing a live session consumes no slot and fences the old generation.
	if _, err = r.Register(ctx, loc("a", "g2"), time.Second); err != nil {
		t.Fatal(err)
	}
	if err = r.Renew(ctx, []routing.Location{a}, time.Second); !errors.Is(err, routing.ErrStale) {
		t.Fatalf("old renew: %v", err)
	}
	if err = r.JoinRoom(ctx, a, "room", time.Second); !errors.Is(err, routing.ErrStale) {
		t.Fatalf("old join: %v", err)
	}
	if err = r.Remove(ctx, a); err != nil {
		t.Fatal(err)
	}
	if got, _ := r.Resolve(ctx, "t", "u", "a"); len(got) != 1 || got[0].Generation != "g2" {
		t.Fatalf("old remove hit replacement: %v", got)
	}

	clock = clock.Add(2 * time.Second)
	if got, _ := r.Resolve(ctx, "t", "u", ""); len(got) != 0 {
		t.Fatalf("expired session resolved: %v", got)
	}
	if nodes, _ := r.ResolveRoom(ctx, "t", "room"); len(nodes) != 0 {
		t.Fatalf("expired room member resolved: %v", nodes)
	}
	// Expired slot is reclaimed for a new session.
	if _, err = r.Register(ctx, loc("b", "g1"), time.Second); err != nil {
		t.Fatalf("expired slot not reclaimed: %v", err)
	}
}

func TestBusDropsWithoutSubscriber(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	tr := NewTransport(NewBus(), "drop")
	if err := tr.Start(ctx, "a", func(context.Context, routing.DeliveryCommand) routing.DeliveryResult {
		return routing.DeliveryResult{}
	}); err != nil {
		t.Fatal(err)
	}
	defer tr.Close(context.Background())
	short, stop := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stop()
	_, err := tr.Deliver(short, "absent", routing.DeliveryCommand{Version: 1, MessageID: "m", TenantID: "t", TargetNode: "absent", ExpiresAt: time.Now().Add(time.Second)})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("want deadline (lost result), got %v", err)
	}
}
