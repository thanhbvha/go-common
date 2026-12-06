package redis

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
	"github.com/thanhbvha/go-common/v2/eventbus"
)

func TestBusRecoversIntakeCapacityAfterAckResponseLoss(t *testing.T) {
	mr := miniredis.RunT(t)
	rc := goredis.NewClient(&goredis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rc.Close() })
	backend := New(rc)
	now := time.Now()
	mr.SetTime(now)
	// This task has one reclaim loop. Age any read-ahead left by an ended
	// session before the next XAUTOCLAIM, without changing the driver's lease.
	rc.AddHook(intakeCommandHook{before: func(_ context.Context, cmd goredis.Cmder) error {
		if cmd.Name() == "xautoclaim" {
			now = now.Add(5 * time.Minute)
			mr.SetTime(now)
		}
		return nil
	}})
	if err := ackOwnedScript.Load(context.Background(), rc).Err(); err != nil {
		t.Fatal(err)
	}
	// Lost responses leave permits unreleased even though Redis already
	// ACKed those jobs. A different prefetched job may still need reclaim.
	hooks := []*postSuccessErrorHook{
		{commands: map[string]bool{"evalsha": true}, scriptHashes: map[string]bool{ackOwnedScript.Hash(): true}},
		{commands: map[string]bool{"evalsha": true}, scriptHashes: map[string]bool{ackOwnedScript.Hash(): true}},
	}
	for _, hook := range hooks {
		rc.AddHook(hook)
	}
	cfg := eventbus.DefaultConfig()
	cfg.Concurrency, cfg.Prefetch = 1, 1
	bus, err := eventbus.Open(cfg, eventbus.WithTransport(backend))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := bus.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	const task = "ack-response-recovery"
	if err := bus.DeclareTask(task, eventbus.WithOption("redis.block", 10*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	calls := make(chan string, 4)
	if err := bus.HandleTask(task, func(ctx context.Context, job eventbus.Job) error {
		select {
		case calls <- job.ID():
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := bus.Start(ctx); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if err := bus.Enqueue(ctx, task, 1); err != nil {
			t.Fatal(err)
		}
	}
	seen := make(map[string]bool, 4)
	for range 4 {
		select {
		case id := <-calls:
			if seen[id] {
				t.Fatal("job handled twice")
			}
			seen[id] = true
		case <-ctx.Done():
			t.Fatal("consumer stalled after ambiguous ACKs")
		}
	}
	for _, hook := range hooks {
		if !hook.fired.Load() {
			t.Fatal("ACK response loss was not injected")
		}
	}
	for {
		stats, err := bus.TopologyStats(ctx, eventbus.TaskRef(task))
		if err != nil {
			t.Fatal(err)
		}
		if stats.Pending == 0 && stats.InFlight == 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatalf("sources remain unsettled: %+v", stats)
		case <-time.After(time.Millisecond):
		}
	}
}
