package eventbus

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

type levelLogger struct {
	noopLogger
	mu      sync.Mutex
	entries []string
}

func (l *levelLogger) add(level, msg string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.entries = append(l.entries, level+":"+msg)
}
func (l *levelLogger) InfoAsync(msg string, _ ...any)  { l.add("info", msg) }
func (l *levelLogger) WarnAsync(msg string, _ ...any)  { l.add("warn", msg) }
func (l *levelLogger) ErrorAsync(msg string, _ ...any) { l.add("error", msg) }

func (l *levelLogger) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.entries...)
}

func runSessionLogs(t *testing.T, sessionErr error, sessions int, opts ...TopologyOption) []string {
	t.Helper()
	logger := &levelLogger{}
	var calls atomic.Int32
	backend := &supervisorTransport{consume: func(context.Context, transport.Subscription, func(transport.Delivery)) error {
		calls.Add(1)
		return sessionErr
	}}
	cfg := DefaultConfig()
	cfg.Concurrency = 1
	cfg.Logger = logger
	e := newEngine(cfg, backend, NewCodec(nil))
	if err := e.DeclareTask("supervised", opts...); err != nil {
		t.Fatal(err)
	}
	handler := func(context.Context, Job) error { return nil }
	if err := e.HandleTask("supervised", handler); err != nil {
		t.Fatal(err)
	}
	atomic.StoreInt32(&e.state, stateRunning)
	done := make(chan struct{})
	e.wg.Add(1)
	go func() {
		e.consumeLoop(TaskTopology, "supervised", "", handler)
		close(done)
	}()
	synctest.Wait()
	for int(calls.Load()) < sessions {
		time.Sleep(40 * time.Second)
		synctest.Wait()
	}
	e.cancel()
	synctest.Wait()
	<-done
	return logger.snapshot()
}

func TestSessionEndedLogLevels(t *testing.T) {
	const msg = "transport consume session ended"
	t.Run("nil and canceled are info", func(t *testing.T) {
		for _, sessionErr := range []error{nil, context.Canceled} {
			synctest.Test(t, func(t *testing.T) {
				for _, entry := range runSessionLogs(t, sessionErr, 3) {
					if entry != "info:"+msg {
						t.Fatalf("entry = %q, want info", entry)
					}
				}
			})
		}
	})
	t.Run("errors warn then escalate", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			entries := runSessionLogs(t, errors.New("disconnected"), 6)
			var warns, errs int
			for i, entry := range entries {
				switch entry {
				case "warn:" + msg:
					warns++
					if i >= maxConsecutiveSessionFailures-1 {
						t.Fatalf("warn at index %d after escalation threshold", i)
					}
				case "error:" + msg:
					errs++
					if i < maxConsecutiveSessionFailures-1 {
						t.Fatalf("error at index %d before escalation threshold", i)
					}
				}
			}
			if warns != maxConsecutiveSessionFailures-1 || errs == 0 {
				t.Fatalf("warns/errors = %d/%d in %v", warns, errs, entries)
			}
		})
	})
}

func TestMaxAttemptsOverrideLoggedOncePerConsumer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entries := runSessionLogs(t, errors.New("disconnected"), 4, WithMaxAttempts(3))
		count := 0
		for _, entry := range entries {
			if entry == "info:MaxAttempts override" {
				count++
			}
		}
		if count != 1 {
			t.Fatalf("override logged %d times across reconnects, want 1: %v", count, entries)
		}
	})
}
