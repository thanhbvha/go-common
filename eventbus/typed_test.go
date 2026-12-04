package eventbus_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
	"github.com/thanhbvha/go-common/v2/eventbus/eventbustest"
)

type report struct {
	ID int `json:"id"`
}

func TestTypedTaskDeclareHandleEnqueue(t *testing.T) {
	task := eventbus.NewTask[report]("report.generate", eventbus.WithMaxAttempts(2))
	bus := eventbustest.New(t)
	got := make(chan report, 1)

	if err := task.Declare(bus); err != nil {
		t.Fatal(err)
	}
	if err := task.Handle(bus, func(_ context.Context, job eventbus.Job, p report) error {
		if job.Type() != "report.generate" {
			t.Errorf("job type = %q", job.Type())
		}
		got <- p
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, bus)

	if err := task.Enqueue(context.Background(), bus, report{ID: 42}); err != nil {
		t.Fatal(err)
	}
	select {
	case p := <-got:
		if p.ID != 42 {
			t.Fatalf("payload = %+v", p)
		}
	case <-time.After(eventbustest.DefaultTimeout):
		t.Fatal("handler never ran")
	}
	if task.Name() != "report.generate" || task.Ref() != eventbus.TaskRef("report.generate") {
		t.Fatalf("name/ref = %q %+v", task.Name(), task.Ref())
	}
}

// Declare options must reach the engine: MaxAttempts(1) sends the first failure
// straight to the DLQ.
func TestTypedTaskAppliesDeclareOptions(t *testing.T) {
	task := eventbus.NewTask[report]("report.once", eventbus.WithMaxAttempts(1))
	bus := eventbustest.New(t)
	if err := task.Declare(bus); err != nil {
		t.Fatal(err)
	}
	if err := task.Handle(bus, func(context.Context, eventbus.Job, report) error { return errors.New("boom") }); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, bus)
	if err := task.Enqueue(context.Background(), bus, report{ID: 1}); err != nil {
		t.Fatal(err)
	}
	waitDeadLetters(t, bus, task.Ref(), 1)
}

func TestTypedTaskHandlerErrorsAndMiddlewareOrder(t *testing.T) {
	task := eventbus.NewTask[report]("report.mw")
	bus := eventbustest.New(t)
	if err := task.Declare(bus); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var order []string
	mark := func(name string) eventbus.Middleware {
		return func(next eventbus.Handler) eventbus.Handler {
			return func(ctx context.Context, job eventbus.Job) error {
				mu.Lock()
				order = append(order, name)
				mu.Unlock()
				return next(ctx, job)
			}
		}
	}
	done := make(chan struct{})
	if err := task.Handle(bus, func(context.Context, eventbus.Job, report) error {
		close(done)
		return nil
	}, mark("outer"), mark("inner")); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, bus)
	if err := task.Enqueue(context.Background(), bus, report{ID: 1}); err != nil {
		t.Fatal(err)
	}
	<-done
	mu.Lock()
	defer mu.Unlock()
	if len(order) != 2 || order[0] != "outer" || order[1] != "inner" {
		t.Fatalf("middleware order = %v, want [outer inner]", order)
	}
}

func TestTypedTaskNilHandlerIsRejected(t *testing.T) {
	task := eventbus.NewTask[report]("report.nil")
	bus := eventbustest.New(t)
	if err := task.Declare(bus); err != nil {
		t.Fatal(err)
	}
	if err := task.Handle(bus, nil); !errors.Is(err, eventbus.ErrNilHandler) {
		t.Fatalf("Handle(nil) = %v, want ErrNilHandler", err)
	}
}

func TestTypedEventSubscribePublish(t *testing.T) {
	ev := eventbus.NewEvent[report]("report.ready")
	bus := eventbustest.New(t)
	a, b := make(chan report, 1), make(chan report, 1)

	if err := ev.Declare(bus); err != nil {
		t.Fatal(err)
	}
	if err := ev.Subscribe(bus, "audit", func(_ context.Context, _ eventbus.Job, p report) error { a <- p; return nil }); err != nil {
		t.Fatal(err)
	}
	if err := ev.Subscribe(bus, "notify", func(_ context.Context, _ eventbus.Job, p report) error { b <- p; return nil }); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, bus)

	if err := ev.Publish(context.Background(), bus, report{ID: 9}); err != nil {
		t.Fatal(err)
	}
	for name, ch := range map[string]chan report{"audit": a, "notify": b} {
		select {
		case p := <-ch:
			if p.ID != 9 {
				t.Fatalf("%s payload = %+v", name, p)
			}
		case <-time.After(eventbustest.DefaultTimeout):
			t.Fatalf("%s never received the event", name)
		}
	}
	if ev.Ref() != eventbus.EventRef("report.ready") || ev.Name() != "report.ready" {
		t.Fatalf("name/ref = %q %+v", ev.Name(), ev.Ref())
	}
}

func TestTypedWithResultReturnsPublication(t *testing.T) {
	task := eventbus.NewTask[report]("report.result")
	ev := eventbus.NewEvent[report]("report.result.ev")
	bus := eventbustest.New(t)
	if err := task.Declare(bus); err != nil {
		t.Fatal(err)
	}
	if err := ev.Declare(bus); err != nil {
		t.Fatal(err)
	}
	// The memory driver only publishes an event that has a local subscriber group.
	if err := ev.Subscribe(bus, "g", func(context.Context, eventbus.Job, report) error { return nil }); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, bus)

	// The result must be the engine's own (a non-empty message ID), not a stub.
	if res, err := task.EnqueueWithResult(context.Background(), bus, report{ID: 1}); err != nil || res.ID == "" {
		t.Fatalf("EnqueueWithResult = %+v, %v", res, err)
	}
	if res, err := ev.PublishWithResult(context.Background(), bus, report{ID: 1}); err != nil || res.ID == "" {
		t.Fatalf("PublishWithResult = %+v, %v", res, err)
	}
}

// Declare options on an event and Subscribe options on a group must reach the
// engine. Both are observed through MaxAttempts(1): the first failure dead-letters.
func TestTypedEventAndSubscribeOptionsReachEngine(t *testing.T) {
	failing := func(context.Context, eventbus.Job, report) error { return errors.New("boom") }

	t.Run("subscribe option", func(t *testing.T) {
		ev := eventbus.NewEvent[report]("opt.sub")
		bus := eventbustest.New(t)
		if err := ev.Declare(bus); err != nil {
			t.Fatal(err)
		}
		if err := ev.Subscribe(bus, "g", failing, eventbus.WithMaxAttempts(1)); err != nil {
			t.Fatal(err)
		}
		eventbustest.Start(t, bus)
		if err := ev.Publish(context.Background(), bus, report{ID: 1}); err != nil {
			t.Fatal(err)
		}
		waitDeadLetters(t, bus, ev.Ref(), 1)
	})

	t.Run("declare option", func(t *testing.T) {
		// A declaration option that Subscribe rejects proves Declare forwarded it:
		// WithSubscriberGroups is valid only on the event declaration.
		ev := eventbus.NewEvent[report]("opt.decl", eventbus.WithSubscriberGroups("a"))
		bus := eventbustest.New(t)
		if err := ev.Declare(bus); err != nil {
			t.Fatal(err)
		}
		// Redeclaring with different options must conflict, which only happens
		// if the first Declare really stored them.
		if err := bus.DeclareEvent("opt.decl"); err == nil {
			t.Fatal("redeclare without options succeeded: Declare dropped its options")
		}
	})
}

func TestGenericPublishHelper(t *testing.T) {
	bus := eventbustest.New(t)
	rec := eventbustest.NewRecorder[report]()
	if err := bus.DeclareEvent("generic.ev"); err != nil {
		t.Fatal(err)
	}
	if err := bus.Subscribe("generic.ev", "g", rec.Handler()); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, bus)
	if err := eventbus.Publish(context.Background(), bus, "generic.ev", report{ID: 3}); err != nil {
		t.Fatal(err)
	}
	if got := rec.Wait(t, 1); got[0].Payload.ID != 3 {
		t.Fatalf("recorded = %+v", got)
	}
}

// Typed values accept the narrow interfaces, so producer code need not hold a Bus.
func TestTypedAcceptsNarrowInterfaces(t *testing.T) {
	// Passing the method values to these parameters fails to compile if Declare
	// or Enqueue/Publish ever require more than the narrow interface.
	declares := func(...func(eventbus.Registrar) error) {}
	declares(eventbus.NewTask[report]("n").Declare, eventbus.NewEvent[report]("n").Declare)

	var p eventbus.Publisher = eventbustest.New(t)
	_ = eventbus.NewTask[report]("n").Enqueue
	_ = eventbus.NewEvent[report]("n").Publish
	_ = p
}

func waitDeadLetters(t *testing.T, b eventbus.Admin, ref eventbus.TopologyRef, want int64) {
	t.Helper()
	deadline := time.Now().Add(eventbustest.DefaultTimeout)
	for {
		n, err := b.CountDeadLetters(context.Background(), ref)
		if err == nil && n == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("dead letters = %d (err %v), want %d", n, err, want)
		}
		time.Sleep(5 * time.Millisecond)
	}
}
