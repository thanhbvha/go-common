//go:build integration

package ratelimit

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Needs a disposable Redis; set RATELIMIT_REDIS_ADDR=host:port. Keys use a
// unique prefix and are removed afterwards, but never point this at shared data.
func integrationClient(t *testing.T) (redis.UniversalClient, string) {
	t.Helper()
	addr := os.Getenv("RATELIMIT_REDIS_ADDR")
	if addr == "" {
		if os.Getenv("EVENTBUS_INTEGRATION_REQUIRED") == "1" {
			t.Fatal("RATELIMIT_REDIS_ADDR is required")
		}
		t.Skip("set RATELIMIT_REDIS_ADDR=host:port")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		t.Fatalf("redis unreachable: %v", err)
	}
	prefix := fmt.Sprintf("it-ratelimit-%d", time.Now().UnixNano())
	t.Cleanup(func() {
		ctx := context.Background()
		iter := client.Scan(ctx, 0, prefix+":*", 100).Iterator()
		for iter.Next(ctx) {
			client.Del(ctx, iter.Val())
		}
		client.Close()
	})
	return client, prefix
}

// Under real concurrency the Lua script must admit exactly Limit requests.
func TestRedisLimiterAdmitsExactlyLimitConcurrently(t *testing.T) {
	client, prefix := integrationClient(t)
	limiter, err := NewRedisLimiter(client, prefix)
	if err != nil {
		t.Fatal(err)
	}
	const limit, callers = 50, 400
	cfg := Config{Limit: limit, Window: 30 * time.Second}
	var allowed, failed atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := limiter.Allow(context.Background(), "hot", cfg)
			switch {
			case err != nil:
				failed.Add(1)
			case res.Allowed:
				allowed.Add(1)
			}
		}()
	}
	wg.Wait()
	if failed.Load() != 0 || allowed.Load() != limit {
		t.Fatalf("allowed=%d failed=%d want allowed=%d", allowed.Load(), failed.Load(), limit)
	}
}

// Real Redis: window expiry, EVALSHA after SCRIPT FLUSH, and TTL repair.
func TestRedisLimiterWindowScriptCacheAndTTLRepair(t *testing.T) {
	client, prefix := integrationClient(t)
	ctx := context.Background()
	limiter, err := NewRedisLimiter(client, prefix)
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Limit: 2, Window: 300 * time.Millisecond}

	for i := 0; i < 2; i++ {
		if res, err := limiter.Allow(ctx, "k", cfg); err != nil || !res.Allowed {
			t.Fatalf("request %d: %+v %v", i, res, err)
		}
	}
	if res, err := limiter.Allow(ctx, "k", cfg); err != nil || res.Allowed || res.ResetAfter <= 0 || res.ResetAfter > cfg.Window {
		t.Fatalf("exhausted: %+v %v", res, err)
	}
	time.Sleep(400 * time.Millisecond)
	if res, err := limiter.Allow(ctx, "k", cfg); err != nil || !res.Allowed || res.Remaining != 1 {
		t.Fatalf("after window: %+v %v", res, err)
	}

	// Script.Run must fall back to EVAL when Redis lost the cached script.
	if err := client.ScriptFlush(ctx).Err(); err != nil {
		t.Fatal(err)
	}
	if res, err := limiter.Allow(ctx, "k", cfg); err != nil || !res.Allowed {
		t.Fatalf("after SCRIPT FLUSH: %+v %v", res, err)
	}

	// An exhausted key that lost its TTL (PERSIST) must get a window again.
	full := prefix + ":stuck"
	if err := client.Set(ctx, full, 2, 0).Err(); err != nil {
		t.Fatal(err)
	}
	res, err := limiter.Allow(ctx, "stuck", cfg)
	if err != nil || res.Allowed || res.ResetAfter != cfg.Window {
		t.Fatalf("ttl-less key: %+v %v", res, err)
	}
	if ttl := client.PTTL(ctx, full).Val(); ttl <= 0 || ttl > cfg.Window {
		t.Fatalf("expiry not restored: %v", ttl)
	}
}

func TestRedisLimiterDenyCacheAgainstRealRedis(t *testing.T) {
	client, prefix := integrationClient(t)
	ctx := context.Background()
	limiter, err := NewRedisLimiter(client, prefix, WithDenyCache(100))
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Limit: 1, Window: 2 * time.Second}
	for i := 0; i < 2; i++ {
		if _, err := limiter.Allow(ctx, "flood", cfg); err != nil {
			t.Fatal(err)
		}
	}

	before := commandCount(t, client)
	for i := 0; i < 200; i++ {
		res, err := limiter.Allow(ctx, "flood", cfg)
		if err != nil || res.Allowed || res.ResetAfter <= 0 || res.ResetAfter > cfg.Window {
			t.Fatalf("cached denial %d: %+v %v", i, res, err)
		}
	}
	// INFO itself is one command; allow it plus slack, far below 200.
	if sent := commandCount(t, client) - before; sent > 5 {
		t.Fatalf("200 denied requests sent %d commands to Redis", sent)
	}
}

func commandCount(t *testing.T, client redis.UniversalClient) int64 {
	t.Helper()
	info, err := client.Info(context.Background(), "commandstats").Result()
	if err != nil {
		t.Fatal(err)
	}
	var total int64
	for _, line := range strings.Split(info, "\n") {
		// cmdstat_get:calls=12,usec=...
		if !strings.HasPrefix(line, "cmdstat_") {
			continue
		}
		_, rest, _ := strings.Cut(line, ":calls=")
		calls, _, _ := strings.Cut(rest, ",")
		n, err := strconv.ParseInt(calls, 10, 64)
		if err != nil {
			t.Fatalf("unparseable commandstats line %q", line)
		}
		total += n
	}
	return total
}
