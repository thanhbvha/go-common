package ratelimit

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
)

func TestRedisLimiter_Allow(t *testing.T) {
	// Setup Miniredis
	mr, err := miniredis.Run()
	if err != nil {
		t.Fatalf("Failed to start miniredis: %v", err)
	}
	defer mr.Close()

	// Setup Redis Client
	rdb := redis.NewClient(&redis.Options{
		Addr: mr.Addr(),
	})
	defer rdb.Close()

	// Setup Limiter
	limiter, err := NewRedisLimiter(rdb, "test_rate")
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{
		Limit:  3,
		Window: 1 * time.Second,
	}

	ctx := context.Background()
	key := "user_123"

	// 1st request
	res, err := limiter.Allow(ctx, key, cfg)
	if err != nil {
		t.Fatalf("Unexpected error: %v", err)
	}
	if !res.Allowed || res.Remaining != 2 {
		t.Errorf("Expected Allowed=true, Remaining=2, got %+v", res)
	}

	// 2nd request
	res, _ = limiter.Allow(ctx, key, cfg)
	if !res.Allowed || res.Remaining != 1 {
		t.Errorf("Expected Allowed=true, Remaining=1, got %+v", res)
	}

	// 3rd request
	res, _ = limiter.Allow(ctx, key, cfg)
	if !res.Allowed || res.Remaining != 0 {
		t.Errorf("Expected Allowed=true, Remaining=0, got %+v", res)
	}

	// 4th request (Should fail)
	res, _ = limiter.Allow(ctx, key, cfg)
	if res.Allowed || res.Remaining != 0 {
		t.Errorf("Expected Allowed=false, Remaining=0, got %+v", res)
	}

	// Fast forward time by 1 second using Miniredis fast forward
	mr.FastForward(1500 * time.Millisecond)

	// 5th request (Should succeed because window is reset)
	res, _ = limiter.Allow(ctx, key, cfg)
	if !res.Allowed || res.Remaining != 2 {
		t.Errorf("Expected Allowed=true after window reset, got %+v", res)
	}
}

func TestLimiterRejectsInvalidPolicyAndUsesMilliseconds(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer client.Close()
	limiter, err := NewRedisLimiter(client, "ms")
	if err != nil {
		t.Fatal(err)
	}
	for _, cfg := range []Config{{Limit: 0, Window: time.Second}, {Limit: 1, Window: 0}, {Limit: -1, Window: time.Second}, {Limit: 1, Window: -time.Second}, {Limit: 1, Window: time.Microsecond}} {
		if _, err := limiter.Allow(context.Background(), "key", cfg); err == nil {
			t.Fatalf("accepted %+v", cfg)
		}
	}
	result, err := limiter.Allow(context.Background(), "key", Config{Limit: 1, Window: 1500 * time.Millisecond})
	if err != nil || result.ResetAfter != 1500*time.Millisecond {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	mr.FastForward(1100 * time.Millisecond)
	result, err = limiter.Allow(context.Background(), "key", Config{Limit: 1, Window: 1500 * time.Millisecond})
	if err != nil || result.Allowed {
		t.Fatalf("window shortened: %+v %v", result, err)
	}
}

func TestDenyCacheSkipsRedisUntilWindowEnds(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer client.Close()
	limiter, err := NewRedisLimiter(client, "deny", WithDenyCache(2))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	cfg := Config{Limit: 1, Window: 200 * time.Millisecond}
	exhaust := func(key string) {
		t.Helper()
		for i := 0; i < 2; i++ {
			if _, err := limiter.Allow(ctx, key, cfg); err != nil {
				t.Fatal(err)
			}
		}
	}

	exhaust("a")
	// Deleting the Redis key proves the next answer comes from the cache.
	mr.Del("deny:a")
	if res, err := limiter.Allow(ctx, "a", cfg); err != nil || res.Allowed || res.ResetAfter <= 0 || res.ResetAfter > cfg.Window {
		t.Fatalf("cached denial: %+v %v", res, err)
	}
	// A different policy for the same key must not reuse the denial.
	if res, err := limiter.Allow(ctx, "a", Config{Limit: 5, Window: 200 * time.Millisecond}); err != nil || !res.Allowed {
		t.Fatalf("policy change served from cache: %+v %v", res, err)
	}
	// After the window ends the cache entry expires.
	time.Sleep(250 * time.Millisecond)
	mr.Del("deny:a")
	if res, err := limiter.Allow(ctx, "a", cfg); err != nil || !res.Allowed {
		t.Fatalf("expired denial still served: %+v %v", res, err)
	}

	// The cache is bounded: with room for 2 keys, a third is not cached.
	exhaust("b")
	exhaust("c")
	exhaust("d")
	mr.Del("deny:d")
	if res, err := limiter.Allow(ctx, "d", cfg); err != nil || !res.Allowed {
		t.Fatalf("over-capacity key was cached: %+v %v", res, err)
	}
}

func TestDenyCacheOptionValidation(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	defer client.Close()
	if _, err := NewRedisLimiter(client, "x", WithDenyCache(0)); err == nil {
		t.Fatal("zero-size deny cache accepted")
	}
}

func TestLimiterRepairsQuotaKeyWithoutExpiry(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer client.Close()
	limiter, err := NewRedisLimiter(client, "bad-expiry")
	if err != nil {
		t.Fatal(err)
	}
	if err := mr.Set("bad-expiry:key", "1"); err != nil {
		t.Fatal(err)
	}
	// Exhausted and TTL-less: must restart a window instead of blocking forever.
	result, err := limiter.Allow(context.Background(), "key", Config{Limit: 1, Window: time.Second})
	if err != nil || result.Allowed || result.ResetAfter != time.Second {
		t.Fatalf("result=%+v err=%v", result, err)
	}
	if mr.TTL("bad-expiry:key") <= 0 {
		t.Fatal("expiry not restored")
	}
	// Below the limit and TTL-less: counted and given an expiry.
	if err := mr.Set("bad-expiry:other", "1"); err != nil {
		t.Fatal(err)
	}
	result, err = limiter.Allow(context.Background(), "other", Config{Limit: 5, Window: time.Second})
	if err != nil || !result.Allowed || mr.TTL("bad-expiry:other") <= 0 {
		t.Fatalf("result=%+v err=%v", result, err)
	}
}
