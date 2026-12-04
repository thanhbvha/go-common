package cache_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/cache"
)

// mapCache is a minimal Cache. wrapNotFound makes Get return a wrapped
// ErrNotFound, like a caller-side layer (metrics, L1/L2) would.
type mapCache struct {
	mu           sync.Mutex
	m            map[string]string
	wrapNotFound bool
}

func (c *mapCache) Get(_ context.Context, key string) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if v, ok := c.m[key]; ok {
		return v, nil
	}
	if c.wrapNotFound {
		return "", fmt.Errorf("layer: %w", cache.ErrNotFound)
	}
	return "", cache.ErrNotFound
}

func (c *mapCache) Set(_ context.Context, key, value string, _ time.Duration) error {
	c.mu.Lock()
	c.m[key] = value
	c.mu.Unlock()
	return nil
}
func (c *mapCache) Delete(context.Context, string) error { return nil }
func (c *mapCache) Clear(context.Context) error          { return nil }
func (c *mapCache) Close() error                         { return nil }

func TestGetOrSetJSON(t *testing.T) {
	type payload struct{ N int }
	ctx := context.Background()
	fetch := func(calls *int) func() (payload, error) {
		return func() (payload, error) { *calls++; return payload{N: 7}, nil }
	}

	t.Run("hit skips fetch", func(t *testing.T) {
		c := &mapCache{m: map[string]string{"k": `{"N":3}`}}
		calls := 0
		got, err := cache.GetOrSetJSON(ctx, c, "k", 0, fetch(&calls))
		if err != nil || got.N != 3 || calls != 0 {
			t.Fatalf("got=%+v err=%v fetchCalls=%d", got, err, calls)
		}
	})

	t.Run("miss fetches and stores", func(t *testing.T) {
		c := &mapCache{m: map[string]string{}}
		calls := 0
		got, err := cache.GetOrSetJSON(ctx, c, "k", 0, fetch(&calls))
		if err != nil || got.N != 7 || calls != 1 || c.m["k"] != `{"N":7}` {
			t.Fatalf("got=%+v err=%v fetchCalls=%d stored=%q", got, err, calls, c.m["k"])
		}
	})

	t.Run("wrapped ErrNotFound is a miss", func(t *testing.T) {
		c := &mapCache{m: map[string]string{}, wrapNotFound: true}
		calls := 0
		got, err := cache.GetOrSetJSON(ctx, c, "k", 0, fetch(&calls))
		if err != nil || got.N != 7 || calls != 1 {
			t.Fatalf("got=%+v err=%v fetchCalls=%d", got, err, calls)
		}
	})

	t.Run("undecodable entry is replaced", func(t *testing.T) {
		c := &mapCache{m: map[string]string{"k": `{"N":"not a number"}`}}
		calls := 0
		got, err := cache.GetOrSetJSON(ctx, c, "k", 0, fetch(&calls))
		if err != nil || got.N != 7 || calls != 1 || c.m["k"] != `{"N":7}` {
			t.Fatalf("got=%+v err=%v fetchCalls=%d stored=%q", got, err, calls, c.m["k"])
		}
	})

	t.Run("fetch error returns zero value even after a partial decode", func(t *testing.T) {
		// "N" decodes before the bad field is hit, so dest is only partly filled.
		type partial struct {
			N int
			S int
		}
		c := &mapCache{m: map[string]string{"k": `{"N":9,"S":"bad"}`}}
		boom := errors.New("boom")
		got, err := cache.GetOrSetJSON(ctx, c, "k", 0, func() (partial, error) { return partial{}, boom })
		if !errors.Is(err, boom) || got != (partial{}) {
			t.Fatalf("got=%+v err=%v", got, err)
		}
	})

	t.Run("other cache errors are returned without fetching", func(t *testing.T) {
		c := &failingCache{err: errors.New("redis down")}
		calls := 0
		_, err := cache.GetOrSetJSON(ctx, c, "k", 0, fetch(&calls))
		if !errors.Is(err, c.err) || calls != 0 {
			t.Fatalf("err=%v fetchCalls=%d", err, calls)
		}
	})
}

type failingCache struct {
	mapCache
	err error
}

func (c *failingCache) Get(context.Context, string) (string, error) { return "", c.err }
