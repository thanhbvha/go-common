package eventbus

import (
	"context"
	"errors"
	"testing"
	"time"
)

// TestAllExitPathsSetConsumerStopped verifies that after Stop all consumer
// goroutines have state ConsumerStopped (not starting/running/reconnecting).
func TestAllExitPathsSetConsumerStopped(t *testing.T) {
	cfg := DefaultConfig()
	gate := make(chan struct{})
	tr := &blockingTransport{} // blocks in Consume until ctx cancelled

	b, err := Open(cfg, WithTransport(tr))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	for _, name := range []string{"job-a", "job-b"} {
		if err := b.DeclareTask(name, handlerFuncOpt()); err != nil {
			t.Fatalf("DeclareTask %s: %v", name, err)
		}
		if err := b.HandleTask(name, func(_ context.Context, _ Job) error { return nil }); err != nil {
			t.Fatalf("HandleTask %s: %v", name, err)
		}
	}
	_ = gate

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := StartReadyOf(b, ctx); err != nil {
		t.Fatalf("StartReadyOf: %v", err)
	}

	if err := b.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	statuses, err := StatusOf(b)
	if err != nil {
		t.Fatalf("StatusOf: %v", err)
	}
	for _, s := range statuses {
		if s.State != ConsumerStopped {
			t.Errorf("consumer %s/%s: want stopped, got %s", s.Name, s.Group, s.State)
		}
	}
}

// TestStartReadyConsumerStopsBeforeReady verifies that StartReady returns
// ErrBusDegraded when a consumer reaches a stopped state (panic storm).
// This exercises the Ready() confirmation at the end of StartReady.
func TestStartReadyConsumerStopsBeforeReady(t *testing.T) {
	cfg := DefaultConfig()
	cfg.PanicStormCooldown = 0 // manual restart only; consumer blocks in stopped_panic_storm
	cfg.RetryPolicy = ConstantBackoff{}

	pt := &panicTransport{panicCount: maxConsecutiveConsumerPanics}

	b, err := Open(cfg, WithTransport(pt))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := b.DeclareTask("panicky-job", handlerFuncOpt()); err != nil {
		t.Fatalf("DeclareTask: %v", err)
	}
	if err := b.HandleTask("panicky-job", func(_ context.Context, _ Job) error { return nil }); err != nil {
		t.Fatalf("HandleTask: %v", err)
	}
	defer b.Close(context.Background())

	// Start manually and wait for panic storm to stop the consumer.
	if err := b.Start(context.Background()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	waitConsumerState(t, b, TaskRef("panicky-job"), "", ConsumerStoppedPanicStorm, 2*time.Second)

	// Ready() must report ErrBusDegraded because the consumer is stopped.
	err = ReadyOf(b)
	if !errors.Is(err, ErrBusDegraded) {
		t.Fatalf("ReadyOf after panic storm: want ErrBusDegraded, got %v", err)
	}
}
