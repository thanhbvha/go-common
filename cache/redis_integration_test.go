//go:build integration

package cache

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Live Redis tests. They reuse the variables exported by .github/scripts/test-brokers.sh
// and only touch keys under a unique namespace or key prefix they create themselves.
// Point them at disposable fixtures only.
func liveRedisClients(t *testing.T) map[string]redis.UniversalClient {
	t.Helper()
	clients := map[string]redis.UniversalClient{}
	if addr := os.Getenv("EVENTBUS_REDIS_ADDR"); addr != "" {
		clients["single"] = redis.NewClient(&redis.Options{Addr: addr})
	}
	if raw := os.Getenv("EVENTBUS_REDIS_CLUSTER_ADDRS"); raw != "" {
		addrs := strings.Split(raw, ",")
		for i := range addrs {
			addrs[i] = strings.TrimSpace(addrs[i])
		}
		clients["cluster"] = redis.NewClusterClient(&redis.ClusterOptions{Addrs: addrs})
	}
	if len(clients) == 0 {
		if os.Getenv("REDIS_INTEGRATION_REQUIRED") == "1" {
			t.Fatal("set EVENTBUS_REDIS_ADDR and/or EVENTBUS_REDIS_CLUSTER_ADDRS")
		}
		t.Skip("set EVENTBUS_REDIS_ADDR and/or EVENTBUS_REDIS_CLUSTER_ADDRS to run live Redis tests")
	}
	for mode, c := range clients {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := c.Ping(ctx).Err()
		cancel()
		if err != nil {
			t.Fatalf("redis %s unavailable: %v", mode, err)
		}
		t.Cleanup(func() { _ = c.Close() })
	}
	return clients
}

// countPrefix counts keys with prefix on every master, so a Cluster result cannot
// hide keys that live on a node the client did not ask.
func countPrefix(t *testing.T, c redis.UniversalClient, prefix string) (total int, perNode []int) {
	t.Helper()
	ctx := context.Background()
	scan := func(node redis.Cmdable) int {
		n := 0
		var cursor uint64
		for {
			keys, next, err := node.Scan(ctx, cursor, prefix+"*", 1000).Result()
			if err != nil {
				t.Fatal(err)
			}
			n += len(keys)
			if cursor = next; cursor == 0 {
				return n
			}
		}
	}
	if cluster, ok := c.(*redis.ClusterClient); ok {
		var mu sync.Mutex
		if err := cluster.ForEachMaster(ctx, func(_ context.Context, node *redis.Client) error {
			n := scan(node)
			mu.Lock()
			perNode = append(perNode, n)
			total += n
			mu.Unlock()
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		return total, perNode
	}
	n := scan(c)
	return n, []int{n}
}

func deleteLiveKeys(c redis.UniversalClient, keys ...string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, k := range keys {
		_ = c.Del(ctx, k).Err()
	}
}

func TestLiveRedisCacheClear(t *testing.T) {
	const keys = 3000
	for mode, client := range liveRedisClients(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			stamp := time.Now().UnixNano()
			target, err := NewRedisCache(client, fmt.Sprintf("it-target-%d", stamp))
			if err != nil {
				t.Fatal(err)
			}
			other, _ := NewRedisCache(client, fmt.Sprintf("it-other-%d", stamp))
			unrelated := fmt.Sprintf("it-unrelated-%d", stamp)
			t.Cleanup(func() {
				_ = target.Clear(context.Background())
				_ = other.Clear(context.Background())
				deleteLiveKeys(client, unrelated)
			})

			for i := range keys {
				if err := target.Set(ctx, fmt.Sprintf("k%d", i), "v", time.Minute); err != nil {
					t.Fatal(err)
				}
			}
			if err := other.Set(ctx, "k", "keep", time.Minute); err != nil {
				t.Fatal(err)
			}
			if err := client.Set(ctx, unrelated, "keep", time.Minute).Err(); err != nil {
				t.Fatal(err)
			}

			total, perNode := countPrefix(t, client, target.prefix)
			if total != keys {
				t.Fatalf("setup wrote %d keys, want %d", total, keys)
			}
			if mode == "cluster" {
				for i, n := range perNode {
					if n == 0 {
						t.Fatalf("master %d holds no keys; the test would not cross slots (per node %v)", i, perNode)
					}
				}
				t.Logf("keys per master before Clear: %v", perNode)
			}

			hook := &roundTripHook{}
			if cluster, ok := client.(*redis.ClusterClient); ok {
				// Clear talks to each master through its own client, which a hook on the
				// ClusterClient never sees (it would count 0 and the check would be vacuous).
				if err := cluster.ForEachMaster(ctx, func(_ context.Context, node *redis.Client) error {
					node.AddHook(hook)
					return nil
				}); err != nil {
					t.Fatal(err)
				}
			} else {
				client.AddHook(hook)
			}
			start := time.Now()
			if err := target.Clear(ctx); err != nil {
				t.Fatalf("Clear: %v", err)
			}
			t.Logf("Clear of %d keys: %v, %d round trips", keys, time.Since(start), hook.n.Load())

			if left, perNode := countPrefix(t, client, target.prefix); left != 0 {
				t.Fatalf("%d keys left after Clear (per node %v)", left, perNode)
			}
			if v, err := other.Get(ctx, "k"); err != nil || v != "keep" {
				t.Fatalf("other namespace damaged: %q %v", v, err)
			}
			if v, err := client.Get(ctx, unrelated).Result(); err != nil || v != "keep" {
				t.Fatalf("unrelated key damaged: %q %v", v, err)
			}
			// Per-key DEL needed ~3000 round trips; the pipelined version is a small fraction.
			if n := hook.n.Load(); n > keys/10 {
				t.Fatalf("Clear used %d round trips for %d keys", n, keys)
			}
		})
	}
}

func TestLiveGetOrSetJSON(t *testing.T) {
	type payload struct{ N int }
	for mode, client := range liveRedisClients(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			c, err := NewRedisCache(client, fmt.Sprintf("it-json-%d", time.Now().UnixNano()))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = c.Clear(context.Background()) })

			calls := 0
			fetch := func() (payload, error) { calls++; return payload{N: 7}, nil }

			if got, err := GetOrSetJSON(ctx, c, "k", time.Minute, fetch); err != nil || got.N != 7 || calls != 1 {
				t.Fatalf("miss: got=%+v err=%v calls=%d", got, err, calls)
			}
			if got, err := GetOrSetJSON(ctx, c, "k", time.Minute, fetch); err != nil || got.N != 7 || calls != 1 {
				t.Fatalf("hit: got=%+v err=%v calls=%d", got, err, calls)
			}
			// A value written by an older schema is replaced, not an error.
			if err := c.Set(ctx, "k", `{"N":"old schema"}`, time.Minute); err != nil {
				t.Fatal(err)
			}
			if got, err := GetOrSetJSON(ctx, c, "k", time.Minute, fetch); err != nil || got.N != 7 || calls != 2 {
				t.Fatalf("undecodable: got=%+v err=%v calls=%d", got, err, calls)
			}
			var back payload
			if err := GetJSON(ctx, c, "k", &back); err != nil || back.N != 7 {
				t.Fatalf("entry not rewritten: %+v %v", back, err)
			}
		})
	}
}

func TestLiveRedisLock(t *testing.T) {
	for mode, client := range liveRedisClients(t) {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			key := fmt.Sprintf("it-lock-%d", time.Now().UnixNano())
			t.Cleanup(func() { deleteLiveKeys(client, key) })

			factory, err := NewRedisLock(client)
			if err != nil {
				t.Fatal(err)
			}
			a, _ := factory.NewSession()
			b, _ := factory.NewSession()

			if ok, err := a.Acquire(ctx, key, 5*time.Second); err != nil || !ok {
				t.Fatalf("a.Acquire: %v %v", ok, err)
			}
			if ok, err := b.Acquire(ctx, key, 5*time.Second); err != nil || ok {
				t.Fatalf("b.Acquire while held: %v %v", ok, err)
			}
			if err := b.Release(ctx, key); !errors.Is(err, ErrLeaseLost) {
				t.Fatalf("non-owner Release = %v, want ErrLeaseLost", err)
			}
			if ok, err := b.Extend(ctx, key, time.Minute); err != nil || ok {
				t.Fatalf("non-owner Extend: %v %v", ok, err)
			}
			if ok, err := a.Extend(ctx, key, time.Minute); err != nil || !ok {
				t.Fatalf("owner Extend: %v %v", ok, err)
			}
			if ttl, _ := client.PTTL(ctx, key).Result(); ttl < 30*time.Second {
				t.Fatalf("TTL after Extend = %v", ttl)
			}
			if err := a.Release(ctx, key); err != nil {
				t.Fatalf("owner Release: %v", err)
			}
			if n, _ := client.Exists(ctx, key).Result(); n != 0 {
				t.Fatal("key survived Release")
			}
			c, _ := factory.NewSession()
			if ok, err := c.Acquire(ctx, key, time.Second); err != nil || !ok {
				t.Fatalf("re-acquire after release: %v %v", ok, err)
			}
		})
	}
}
