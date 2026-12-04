package cache

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

// roundTripHook counts network round trips; a pipeline is one round trip.
type roundTripHook struct{ n atomic.Int64 }

func (h *roundTripHook) DialHook(next redis.DialHook) redis.DialHook { return next }
func (h *roundTripHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error { h.n.Add(1); return next(ctx, cmd) }
}
func (h *roundTripHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error { h.n.Add(1); return next(ctx, cmds) }
}

func TestRedisCacheClearBatchesDeletes(t *testing.T) {
	const keys = 2500
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	ctx := context.Background()

	target, _ := NewRedisCache(client, "target")
	other, _ := NewRedisCache(client, "other")
	for i := range keys {
		if err := target.Set(ctx, fmt.Sprintf("k%d", i), "v", 0); err != nil {
			t.Fatal(err)
		}
	}
	if err := other.Set(ctx, "k", "keep", 0); err != nil {
		t.Fatal(err)
	}
	if err := client.Set(ctx, "unrelated", "keep", 0).Err(); err != nil {
		t.Fatal(err)
	}

	hook := &roundTripHook{}
	client.AddHook(hook)
	if err := target.Clear(ctx); err != nil {
		t.Fatal(err)
	}

	if got := len(mr.Keys()); got != 2 {
		t.Fatalf("keys left = %d, want 2 (other namespace and unrelated)", got)
	}
	// One DEL per key needed 2500+ round trips. Batching is far below that.
	if n := hook.n.Load(); n > keys/10 {
		t.Fatalf("Clear used %d round trips for %d keys", n, keys)
	}
}
