package eventbustest_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
	"github.com/thanhbvha/go-common/v2/eventbus/eventbustest"
)

type order struct {
	ID int `json:"id"`
}

// fakeT records Fatalf instead of ending the test, so failure paths are testable.
type fakeT struct {
	testing.TB
	failed bool
	msg    string
}

func (f *fakeT) Helper() {}
func (f *fakeT) Fatalf(format string, args ...any) {
	f.failed = true
	f.msg = format
}

func TestTaskDeliveryIsRecorded(t *testing.T) {
	bus := eventbustest.New(t)
	rec := eventbustest.NewRecorder[order]()
	if err := bus.DeclareTask("orders"); err != nil {
		t.Fatal(err)
	}
	if err := bus.HandleTask("orders", rec.Handler()); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, bus)

	if err := bus.Enqueue(context.Background(), "orders", order{ID: 7}); err != nil {
		t.Fatal(err)
	}
	got := rec.Wait(t, 1)
	if len(got) != 1 || got[0].Payload.ID != 7 || got[0].Type != "orders" || got[0].Attempt != 1 {
		t.Fatalf("recorded = %+v", got)
	}
}

func TestEventFansOutToEverySubscriber(t *testing.T) {
	bus := eventbustest.New(t)
	a, b := eventbustest.NewRecorder[order](), eventbustest.NewRecorder[order]()
	if err := bus.DeclareEvent("order.created"); err != nil {
		t.Fatal(err)
	}
	if err := bus.Subscribe("order.created", "audit", a.Handler()); err != nil {
		t.Fatal(err)
	}
	if err := bus.Subscribe("order.created", "notify", b.Handler()); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, bus)

	if err := bus.Publish(context.Background(), "order.created", order{ID: 1}); err != nil {
		t.Fatal(err)
	}
	if len(a.Wait(t, 1)) != 1 || len(b.Wait(t, 1)) != 1 {
		t.Fatal("each subscriber group must receive the event once")
	}
}

func TestRetryShowsIncreasingAttempt(t *testing.T) {
	bus := eventbustest.New(t, func(c *eventbus.Config) {
		c.RetryPolicy = eventbus.ConstantBackoff{Delay: time.Millisecond}
	})
	rec := eventbustest.NewRecorder[order]()
	rec.Err = errors.New("boom")
	if err := bus.DeclareTask("orders", eventbus.WithMaxAttempts(3)); err != nil {
		t.Fatal(err)
	}
	if err := bus.HandleTask("orders", rec.Handler()); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, bus)

	if err := bus.Enqueue(context.Background(), "orders", order{ID: 1}); err != nil {
		t.Fatal(err)
	}
	got := rec.Wait(t, 3)
	for i, r := range got[:3] {
		if r.Attempt != i+1 {
			t.Fatalf("delivery %d attempt = %d, want %d", i, r.Attempt, i+1)
		}
	}
	rec.AssertNone(t, 100*time.Millisecond) // MaxAttempts=3: no fourth call
}

func TestUndecodablePayloadIsDeadLetteredNotRecorded(t *testing.T) {
	bus := eventbustest.New(t)
	rec := eventbustest.NewRecorder[order]()
	if err := bus.DeclareTask("orders"); err != nil {
		t.Fatal(err)
	}
	if err := bus.HandleTask("orders", rec.Handler()); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, bus)

	if err := bus.Enqueue(context.Background(), "orders", "not-an-order"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(eventbustest.DefaultTimeout)
	for {
		n, err := bus.CountDeadLetters(context.Background(), eventbus.TaskRef("orders"))
		if err == nil && n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("dead letters = %d (err %v), want 1", n, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := rec.All(); len(got) != 0 {
		t.Fatalf("undecodable payload was recorded: %+v", got)
	}
}

func TestWaitFailsOnTimeout(t *testing.T) {
	ft := &fakeT{TB: t}
	eventbustest.NewRecorder[order]().WaitWithin(ft, 1, 10*time.Millisecond)
	if !ft.failed {
		t.Fatal("WaitWithin must fail when no delivery arrives")
	}
}

func TestAssertNoneFailsWhenDeliveryArrives(t *testing.T) {
	bus := eventbustest.New(t)
	rec := eventbustest.NewRecorder[order]()
	if err := bus.DeclareTask("orders"); err != nil {
		t.Fatal(err)
	}
	if err := bus.HandleTask("orders", rec.Handler()); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, bus)

	// Enqueue inside the window: a delivery before the call would be ignored.
	go func() {
		time.Sleep(20 * time.Millisecond)
		_ = bus.Enqueue(context.Background(), "orders", order{ID: 1})
	}()
	ft := &fakeT{TB: t}
	rec.AssertNone(ft, 500*time.Millisecond)
	if !ft.failed {
		t.Fatal("AssertNone must fail when a delivery arrives in the window")
	}
}

func TestStartAcceptsNarrowLifecycle(t *testing.T) {
	var _ eventbus.Lifecycle = eventbustest.New(t) // helpers take the narrow interface
}
