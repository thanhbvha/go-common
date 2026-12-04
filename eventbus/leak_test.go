package eventbus

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// Goroutine leak helper. No third-party
// dependency: it compares runtime.Stack dumps taken before and after a test.
//
// Only goroutines that did not exist at snapshot time AND have a frame in this
// module's eventbus packages are reported, so unrelated runtime, testing and
// timer goroutines never produce a false positive.

const eventbusFramePrefix = "go-common/v2/eventbus"

func goroutineStacks() map[int]string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	stacks := make(map[int]string)
	for _, block := range strings.Split(string(buf), "\n\n") {
		var id int
		if _, err := fmt.Sscanf(block, "goroutine %d [", &id); err == nil {
			stacks[id] = block
		}
	}
	return stacks
}

// findLeakedGoroutines returns the new eventbus goroutines still alive after
// wait. It retries briefly because goroutines legitimately need a moment to
// observe cancellation and exit after Drain/Close returns.
func findLeakedGoroutines(before map[int]string, wait time.Duration) []string {
	deadline := time.Now().Add(wait)
	for {
		var leaked []string
		for id, stack := range goroutineStacks() {
			if _, existed := before[id]; existed {
				continue
			}
			if strings.Contains(stack, eventbusFramePrefix) {
				leaked = append(leaked, stack)
			}
		}
		if len(leaked) == 0 || !time.Now().Before(deadline) {
			sort.Strings(leaked)
			return leaked
		}
		runtime.Gosched()
		time.Sleep(5 * time.Millisecond)
	}
}

// assertNoGoroutineLeak snapshots the goroutines now and fails the test if any
// new eventbus goroutine is still alive when the test ends.
//
// Call it first in the test, before creating a bus: t.Cleanup is LIFO, so the
// check then runs after the bus's own cleanup. Inside synctest.Test, call it
// inside the bubble function, otherwise the bubble's own goroutine is new.
func assertNoGoroutineLeak(t *testing.T) {
	t.Helper()
	before := goroutineStacks()
	t.Cleanup(func() {
		if leaked := findLeakedGoroutines(before, 2*time.Second); len(leaked) > 0 {
			t.Errorf("%d goroutine(s) leaked:\n\n%s", len(leaked), strings.Join(leaked, "\n\n"))
		}
	})
}

func TestLeakHelperDetectsLeakAndIgnoresExistingGoroutines(t *testing.T) {
	preexisting := make(chan struct{})
	go func() { <-preexisting }()
	defer close(preexisting)
	// Let the goroutine above start so it is part of the snapshot.
	time.Sleep(20 * time.Millisecond)
	before := goroutineStacks()

	if leaked := findLeakedGoroutines(before, 20*time.Millisecond); len(leaked) != 0 {
		t.Fatalf("reported %d goroutine(s) that existed before the snapshot", len(leaked))
	}

	release := make(chan struct{})
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		<-release
	}()
	if leaked := findLeakedGoroutines(before, 20*time.Millisecond); len(leaked) != 1 {
		t.Fatalf("leaked = %d, want 1 (the goroutine blocked on release)", len(leaked))
	}
	close(release)
	<-exited
	if leaked := findLeakedGoroutines(before, 2*time.Second); len(leaked) != 0 {
		t.Fatalf("leaked = %d after the goroutine exited, want 0", len(leaked))
	}
}

// Start provisions and runs every consumer; Drain must stop all of them.
func TestNoGoroutineLeakStartAndDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		assertNoGoroutineLeak(t)
		backend := &lifecycleTransport{}
		b, err := Open(DefaultConfig(), WithTransport(backend))
		if err != nil {
			t.Fatal(err)
		}
		if err := b.DeclareTask("task"); err != nil {
			t.Fatal(err)
		}
		if err := b.HandleTask("task", func(context.Context, Job) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if err := b.DeclareEvent("event"); err != nil {
			t.Fatal(err)
		}
		for _, group := range []string{"a", "b"} {
			if err := b.Subscribe("event", group, func(context.Context, Job) error { return nil }); err != nil {
				t.Fatal(err)
			}
		}
		if err := b.Start(context.Background()); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if got := backend.consumes.Load(); got != 3 {
			t.Fatalf("consumers running = %d, want 3", got)
		}
		if err := b.Drain(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

// A bus that is closed without ever starting must not start goroutines.
func TestNoGoroutineLeakCloseWithoutStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		assertNoGoroutineLeak(t)
		b, err := Open(DefaultConfig(), WithTransport(&lifecycleTransport{}))
		if err != nil {
			t.Fatal(err)
		}
		if err := b.DeclareTask("task"); err != nil {
			t.Fatal(err)
		}
		if err := b.Close(context.Background()); err != nil {
			t.Fatal(err)
		}
	})
}

// Every Pause/Resume cycle restarts the consumer session. Repeated cycles must
// not accumulate goroutines. Runs outside synctest on purpose: the helper must
// work in real time too.
func TestNoGoroutineLeakPauseResumeCycles(t *testing.T) {
	assertNoGoroutineLeak(t)
	const cycles = 5
	backend := &topologyControlTransport{started: make(chan int, 2*cycles+2), stopped: make(chan int, 2*cycles+2)}
	b, err := Open(DefaultConfig(), WithTransport(backend))
	if err != nil {
		t.Fatal(err)
	}
	if err := b.DeclareTask("controlled"); err != nil {
		t.Fatal(err)
	}
	if err := b.HandleTask("controlled", func(context.Context, Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := b.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	awaitInt(t, backend.started, 1)
	for i := 1; i <= cycles; i++ {
		if err := b.Pause(context.Background(), "controlled"); err != nil {
			t.Fatal(err)
		}
		awaitInt(t, backend.stopped, i)
		// Give the consume loop time to observe the pause. Resuming at once makes
		// it treat the ended session as a failure and back off exponentially,
		// which is unrelated to leaks.
		time.Sleep(50 * time.Millisecond)
		if err := b.Resume(context.Background(), "controlled"); err != nil {
			t.Fatal(err)
		}
		awaitInt(t, backend.started, i+1)
	}
	if err := b.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
}

// Each failed session is replaced by a new one after backoff. The failed
// session's workers must be gone, not stacked up behind the new one.
func TestNoGoroutineLeakSessionReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		assertNoGoroutineLeak(t)
		var sessions atomic.Int32
		backend := &supervisorTransport{consume: func(ctx context.Context, _ transport.Subscription, _ func(transport.Delivery)) error {
			if sessions.Add(1) <= 3 {
				return errors.New("disconnected")
			}
			<-ctx.Done()
			return ctx.Err()
		}}
		e, done := startTestSupervisor(t, backend, func(context.Context, Job) error { return nil })
		for sessions.Load() < 4 {
			synctest.Wait()
			time.Sleep(time.Second)
		}
		synctest.Wait()
		e.cancel()
		synctest.Wait()
		<-done
		e.workerCancel()
	})
}

// A consumer that panics until the supervisor gives up must still release its
// session goroutines on every attempt.
func TestNoGoroutineLeakPanicStorm(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		assertNoGoroutineLeak(t)
		var calls atomic.Int32
		backend := &supervisorTransport{consume: func(context.Context, transport.Subscription, func(transport.Delivery)) error {
			calls.Add(1)
			panic("storm")
		}}
		e, done := startTestSupervisor(t, backend, func(context.Context, Job) error { return nil })
		for calls.Load() < maxConsecutiveConsumerPanics {
			synctest.Wait()
			time.Sleep(5 * time.Second)
		}
		synctest.Wait()
		<-done
		e.workerCancel()
	})
}

// A worker that panics fails its session; the replacement session must not
// inherit the dead worker or its delivery.
func TestNoGoroutineLeakWorkerPanicReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		assertNoGoroutineLeak(t)
		var sessions atomic.Int32
		delivery := &panickingMessageDelivery{workerPoolDelivery: workerPoolDelivery{settled: make(chan struct{})}}
		backend := &supervisorTransport{consume: func(ctx context.Context, _ transport.Subscription, deliver func(transport.Delivery)) error {
			if sessions.Add(1) == 1 {
				deliver(delivery)
			}
			<-ctx.Done()
			return ctx.Err()
		}}
		e, done := startTestSupervisor(t, backend, func(context.Context, Job) error { return nil })
		synctest.Wait()
		time.Sleep(150 * time.Millisecond)
		synctest.Wait()
		if got := sessions.Load(); got != 2 {
			t.Fatalf("sessions = %d, want 2", got)
		}
		e.cancel()
		synctest.Wait()
		<-done
		e.workerCancel()
	})
}
