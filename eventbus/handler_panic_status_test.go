package eventbus_test

import (
	"context"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
	"github.com/thanhbvha/go-common/v2/eventbus/eventbustest"
)

// The runbook and reference say a panicking handler is a handler failure, not a
// panic storm: the consumer stays running and each message is dead-lettered.
// Only recovered infrastructure panics (transport, worker, heartbeat,
// settlement) stop a consumer, which panic_storm_test.go covers.
func TestHandlerPanicsNeverStopTheConsumer(t *testing.T) {
	const messages = 12 // more than the 5-in-a-row storm threshold
	b := eventbustest.New(t, func(c *eventbus.Config) { c.RetryPolicy = eventbus.ConstantBackoff{Delay: time.Millisecond} })
	if err := b.DeclareTask("t", eventbus.WithMaxAttempts(1)); err != nil {
		t.Fatal(err)
	}
	if err := b.HandleTask("t", func(context.Context, eventbus.Job) error { panic("handler boom") }); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, b)
	for i := range messages {
		if err := b.Enqueue(context.Background(), "t", i); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(eventbustest.DefaultTimeout)
	for {
		n, err := b.CountDeadLetters(context.Background(), eventbus.TaskRef("t"))
		if err == nil && n == messages {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("dead letters = %d (err %v), want %d", n, err, messages)
		}
		time.Sleep(5 * time.Millisecond)
	}
	statuses, err := eventbus.StatusOf(b)
	if err != nil || len(statuses) != 1 {
		t.Fatalf("StatusOf = %v, %v", statuses, err)
	}
	if statuses[0].State != eventbus.ConsumerRunning {
		t.Fatalf("consumer state = %v after %d handler panics, want running", statuses[0].State, messages)
	}
	if err := eventbus.ReadyOf(b); err != nil {
		t.Fatalf("Ready = %v, want nil", err)
	}
}
