package eventbus

import (
	"testing"
	"time"
)

// TestCloseReadyUnblocksOnStop checks that closeReady closes readyCh even if
// setRunning was never called, so that StartReady is not blocked forever when a
// consumer stops early.
func TestCloseReadyUnblocksOnStop(t *testing.T) {
	cfg := DefaultConfig()
	e := &consumerStateEntry{
		kind:      TaskTopology,
		name:      "job",
		group:     "",
		state:     ConsumerStarting,
		restartCh: make(chan struct{}, 1),
		readyCh:   make(chan struct{}),
	}
	_ = cfg // used for context only

	// readyCh must be open (setRunning never called).
	select {
	case <-e.readyCh:
		t.Fatal("readyCh should not be closed yet")
	default:
	}

	// Simulate a stop path: state → stopped, then closeReady.
	e.set(ConsumerStopped)
	e.closeReady()

	// readyCh must now be closed.
	select {
	case <-e.readyCh:
		// good
	case <-time.After(100 * time.Millisecond):
		t.Fatal("readyCh not closed after closeReady; StartReady would block forever")
	}
}

// TestCloseReadyIdempotentAfterSetRunning verifies that calling closeReady
// after setRunning is a no-op (no double-close panic).
func TestCloseReadyIdempotentAfterSetRunning(t *testing.T) {
	e := &consumerStateEntry{
		kind:      TaskTopology,
		name:      "job",
		group:     "",
		state:     ConsumerStarting,
		restartCh: make(chan struct{}, 1),
		readyCh:   make(chan struct{}),
	}

	// setRunning closes readyCh via readyOnce.
	e.setRunning()

	// closeReady must not panic (double-close would panic).
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("closeReady panicked after setRunning: %v", r)
		}
	}()
	e.closeReady()

	// Channel must still be closed.
	select {
	case <-e.readyCh:
		// good
	default:
		t.Fatal("readyCh not closed")
	}
}
