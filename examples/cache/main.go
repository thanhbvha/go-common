package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/thanhbvha/go-common/v2/cache"
)

// Every section runs by default. With REDIS_ADDR unset the Redis sections use an
// embedded in-memory server (miniredis), so nothing needs to be installed:
//
//	go run .                              # embedded Redis
//	REDIS_ADDR=localhost:6379 go run .    # a real, disposable Redis
//
// With a real Redis the example only touches keys under names it generates, and
// removes them at the end. Do not point it at a production database.
func main() {
	fmt.Println("=== Cache Module Examples ===")

	runMemoryCacheExample() // 1: Ristretto local cache, TTL, admission, metrics, Close
	client, expire, stop := redisFixture()
	defer stop()
	runRedisCacheExample(client, expire)      // 2: namespaces, TTL, scoped Clear
	runJSONExample()                          // 3: SetJSON, GetJSON, GetOrSetJSON
	runTwoLevelExample(client)                // 4: L1 + L2 read-through, written by hand
	runDistributedLockExample(client, expire) // 5: ownership sessions
	runStampedeExample()                      // 6: concurrent misses
}

// =====================================================================
// SETUP
// =====================================================================

// redisFixture returns a client, a function that moves Redis time forward by d, and
// a cleanup function. Embedded miniredis never expires keys on its own, so the
// example advances its clock; a real Redis expires keys by wall-clock time.
func redisFixture() (client redis.UniversalClient, expire func(time.Duration), stop func()) {
	if addr := os.Getenv("REDIS_ADDR"); addr != "" {
		c := redis.NewClient(&redis.Options{Addr: addr})
		if err := c.Ping(context.Background()).Err(); err != nil {
			fmt.Println("REDIS_ADDR unreachable:", err)
			os.Exit(1)
		}
		fmt.Println("(Redis sections use", addr+")")
		return c, time.Sleep, func() { _ = c.Close() }
	}
	mr, err := miniredis.Run()
	if err != nil {
		fmt.Println("embedded redis:", err)
		os.Exit(1)
	}
	fmt.Println("(Redis sections use an embedded miniredis; set REDIS_ADDR for a real server)")
	c := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	return c, mr.FastForward, func() { _ = c.Close(); mr.Close() }
}

// eventually polls cond. Ristretto admits writes asynchronously, so a Set is not
// visible to Get immediately; polling beats a fixed time.Sleep.
func eventually(cond func() bool) bool {
	for range 200 {
		if cond() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return false
}

func closeCache(c cache.Cache) {
	if err := c.Close(); err != nil {
		fmt.Println("close:", err)
	}
}

// =====================================================================
// 1. LOCAL MEMORY CACHE (Ristretto: fast, single process)
// =====================================================================
func runMemoryCacheExample() {
	fmt.Println("\n--- 1. Memory cache (Ristretto) ---")
	ctx := context.Background()

	// MaxCost is in bytes of value plus per-entry overhead, not process RSS. Options
	// are optional: the defaults scale NumCounters with the capacity. Metrics has a
	// small cost, so enable it only when you read the counters.
	mem, err := cache.NewMemoryCache(16<<20, cache.MemoryOptions{Metrics: true})
	if err != nil {
		fmt.Println("init:", err)
		return
	}
	defer closeCache(mem)

	if err := mem.Set(ctx, "greeting", "hello", time.Minute); err != nil {
		fmt.Println("set:", err)
		return
	}
	// A successful Set is an admission request, not a durable write: Ristretto may
	// drop it by policy, and it becomes readable asynchronously.
	if eventually(func() bool { v, err := mem.Get(ctx, "greeting"); return err == nil && v == "hello" }) {
		fmt.Println("hit: greeting = hello")
	}

	_, err = mem.Get(ctx, "never-set")
	fmt.Println("missing key is ErrNotFound:", errors.Is(err, cache.ErrNotFound))

	// TTL: zero means no expiry, a negative TTL is rejected.
	fmt.Println("negative TTL rejected:", mem.Set(ctx, "k", "v", -time.Second) != nil)
	_ = mem.Set(ctx, "short", "lived", 100*time.Millisecond)
	eventually(func() bool { _, err := mem.Get(ctx, "short"); return err == nil })
	time.Sleep(250 * time.Millisecond)
	_, err = mem.Get(ctx, "short")
	fmt.Println("expired after TTL:", errors.Is(err, cache.ErrNotFound))

	// Metrics returns Ristretto's counters, or nil when the option is off. Read them
	// before Clear (which resets them) and before Close.
	if m := mem.Metrics(); m != nil {
		fmt.Printf("metrics: hits=%d misses=%d keysAdded=%d\n", m.Hits(), m.Misses(), m.KeysAdded())
	}

	// Delete removes one key; Clear empties the whole cache.
	_ = mem.Delete(ctx, "greeting")
	eventually(func() bool { _, err := mem.Get(ctx, "greeting"); return err != nil })
	_, err = mem.Get(ctx, "greeting")
	fmt.Println("deleted:", errors.Is(err, cache.ErrNotFound))
	_ = mem.Clear(ctx)

	// Close is terminal and safe to call twice; later calls return ErrClosed.
	closeCache(mem)
	_, err = mem.Get(ctx, "greeting")
	fmt.Println("after Close:", errors.Is(err, cache.ErrClosed))

	// Invalid configuration is rejected up front.
	_, err = cache.NewMemoryCache(0)
	fmt.Println("zero capacity rejected:", err != nil)
}

// =====================================================================
// 2. REDIS CACHE (shared across processes)
// =====================================================================
func runRedisCacheExample(client redis.UniversalClient, expire func(time.Duration)) {
	fmt.Println("\n--- 2. Redis cache ---")
	ctx := context.Background()
	stamp := time.Now().UnixNano()

	// A namespace is required. Keys are stored under an encoded prefix, so two
	// caches on one Redis never see each other's keys.
	orders, err := cache.NewRedisCache(client, fmt.Sprintf("orders:%d", stamp))
	if err != nil {
		fmt.Println("init:", err)
		return
	}
	users, _ := cache.NewRedisCache(client, fmt.Sprintf("users:%d", stamp))
	unrelated := fmt.Sprintf("example-unrelated-%d", stamp)
	defer func() {
		_ = orders.Clear(ctx)
		_ = users.Clear(ctx)
		_ = client.Del(ctx, unrelated).Err()
	}()

	_, err = cache.NewRedisCache(client, "  ")
	fmt.Println("blank namespace rejected:", err != nil)

	_ = orders.Set(ctx, "123", "order-data", time.Minute)
	_ = users.Set(ctx, "123", "user-data", time.Minute) // same key, other namespace
	_ = client.Set(ctx, unrelated, "keep", 0).Err()

	v, _ := orders.Get(ctx, "123")
	fmt.Println("orders[123] =", v)
	v, _ = users.Get(ctx, "123")
	fmt.Println("users[123]  =", v)

	// Redis expires the key itself; the cache does not poll.
	_ = orders.Set(ctx, "short", "lived", 50*time.Millisecond)
	expire(100 * time.Millisecond)
	_, err = orders.Get(ctx, "short")
	fmt.Println("expired after TTL:", errors.Is(err, cache.ErrNotFound))

	// Clear removes this namespace only. It scans and deletes by prefix (on every
	// master in a Cluster) and never calls FLUSHDB. It is best effort: writes that
	// race with it can survive, and SCAN walks the whole keyspace, so its cost grows
	// with the size of the Redis database.
	_ = orders.Clear(ctx)
	_, err = orders.Get(ctx, "123")
	fmt.Println("orders cleared:", errors.Is(err, cache.ErrNotFound))
	v, _ = users.Get(ctx, "123")
	fmt.Println("users untouched:", v == "user-data")
	left, _ := client.Get(ctx, unrelated).Result()
	fmt.Println("unrelated key untouched:", left == "keep")

	// Close does nothing: the Redis client is borrowed, so you close it.
	fmt.Println("Close is a no-op:", orders.Close() == nil)
}

// =====================================================================
// 3. JSON HELPERS
// =====================================================================
type UserProfile struct {
	ID    int      `json:"id"`
	Name  string   `json:"name"`
	Roles []string `json:"roles"`
}

func runJSONExample() {
	fmt.Println("\n--- 3. JSON helpers ---")
	ctx := context.Background()
	mem, err := cache.NewMemoryCache(16 << 20)
	if err != nil {
		fmt.Println("init:", err)
		return
	}
	defer closeCache(mem)

	user := UserProfile{ID: 1, Name: "Admin", Roles: []string{"admin", "editor"}}
	if err := cache.SetJSON(ctx, mem, "user:1", user, time.Minute); err != nil {
		fmt.Println("SetJSON:", err)
		return
	}
	var got UserProfile
	eventually(func() bool { return cache.GetJSON(ctx, mem, "user:1", &got) == nil })
	fmt.Printf("GetJSON: %+v\n", got)

	var none UserProfile
	err = cache.GetJSON(ctx, mem, "user:404", &none)
	fmt.Println("GetJSON on a missing key is ErrNotFound:", errors.Is(err, cache.ErrNotFound))

	// GetOrSetJSON is cache-aside: return the cached value, or call fetch on a miss
	// and store the result.
	var fetches atomic.Int32
	load := func() (UserProfile, error) {
		fetches.Add(1)
		return UserProfile{ID: 2, Name: "Loaded", Roles: []string{"viewer"}}, nil
	}
	first, _ := cache.GetOrSetJSON(ctx, mem, "user:2", time.Minute, load)
	eventually(func() bool { _, err := mem.Get(ctx, "user:2"); return err == nil })
	second, _ := cache.GetOrSetJSON(ctx, mem, "user:2", time.Minute, load)
	fmt.Printf("GetOrSetJSON: %s then %s, fetch calls = %d\n", first.Name, second.Name, fetches.Load())

	// A cached value that no longer decodes (a field changed type between releases)
	// is treated as a miss and overwritten, so one bad entry cannot fail every
	// request until it expires.
	_ = mem.Set(ctx, "user:3", `{"id":"not-a-number"}`, time.Minute)
	eventually(func() bool { _, err := mem.Get(ctx, "user:3"); return err == nil })
	healed, err := cache.GetOrSetJSON(ctx, mem, "user:3", time.Minute, load)
	fmt.Printf("undecodable entry replaced: name=%s err=%v\n", healed.Name, err)

	// An error from fetch is returned as is and nothing is cached.
	boom := errors.New("database down")
	_, err = cache.GetOrSetJSON(ctx, mem, "user:4", time.Minute, func() (UserProfile, error) { return UserProfile{}, boom })
	_, missErr := mem.Get(ctx, "user:4")
	fmt.Println("fetch error returned:", errors.Is(err, boom), "| nothing cached:", errors.Is(missErr, cache.ErrNotFound))
}

// =====================================================================
// 4. TWO LEVELS (L1 memory + L2 Redis), composed by hand
// =====================================================================

// The package does not coordinate L1 and L2: there is no cross-node invalidation
// and no database consistency. This is the usual read-through you can build from
// the two Cache values. Keep the L1 TTL short, because other nodes can change L2
// without telling this process.
func runTwoLevelExample(client redis.UniversalClient) {
	fmt.Println("\n--- 4. Two levels (L1 memory + L2 Redis) ---")
	ctx := context.Background()
	l1, err := cache.NewMemoryCache(16 << 20)
	if err != nil {
		fmt.Println("init:", err)
		return
	}
	defer closeCache(l1)
	l2, err := cache.NewRedisCache(client, fmt.Sprintf("two-level:%d", time.Now().UnixNano()))
	if err != nil {
		fmt.Println("init:", err)
		return
	}
	defer l2.Clear(ctx)

	var sourceCalls atomic.Int32
	source := func(key string) (string, error) { sourceCalls.Add(1); return "value-of-" + key, nil }

	lookup := func(key string) (string, string, error) {
		if v, err := l1.Get(ctx, key); err == nil {
			return v, "L1", nil
		} else if !errors.Is(err, cache.ErrNotFound) {
			return "", "", err
		}
		if v, err := l2.Get(ctx, key); err == nil {
			_ = l1.Set(ctx, key, v, 10*time.Second) // backfill L1, short TTL
			return v, "L2", nil
		} else if !errors.Is(err, cache.ErrNotFound) {
			return "", "", err
		}
		v, err := source(key)
		if err != nil {
			return "", "", err
		}
		_ = l2.Set(ctx, key, v, time.Minute)
		_ = l1.Set(ctx, key, v, 10*time.Second)
		return v, "source", nil
	}

	for i := 1; i <= 2; i++ {
		v, from, _ := lookup("item")
		fmt.Printf("lookup %d: %s (from %s)\n", i, v, from)
		eventually(func() bool { _, err := l1.Get(ctx, "item"); return err == nil })
	}
	_ = l1.Delete(ctx, "item") // simulate a second process that has not cached it yet
	eventually(func() bool { _, err := l1.Get(ctx, "item"); return err != nil })
	_, from, _ := lookup("item")
	fmt.Printf("lookup 3 after L1 eviction: from %s, source calls = %d\n", from, sourceCalls.Load())
}

// =====================================================================
// 5. DISTRIBUTED LOCK (token-checked ownership sessions on one Redis)
// =====================================================================
func runDistributedLockExample(client redis.UniversalClient, expire func(time.Duration)) {
	fmt.Println("\n--- 5. Distributed lock ---")
	ctx := context.Background()
	key := fmt.Sprintf("example:lease:%d", time.Now().UnixNano())
	defer func() { _ = client.Del(ctx, key).Err() }()

	// One factory per client; create one session per execution. A session holds a
	// random token, so a stale owner cannot touch a later owner's lease.
	factory, err := cache.NewRedisLock(client)
	if err != nil {
		fmt.Println("init:", err)
		return
	}
	worker1, _ := factory.NewSession()
	worker2, _ := factory.NewSession()

	// Acquire needs a TTL of at least 1ms, so a crashed holder cannot block forever.
	ok, err := worker1.Acquire(ctx, key, 5*time.Second)
	fmt.Println("worker1 acquired:", ok, err)
	ok, err = worker2.Acquire(ctx, key, 5*time.Second)
	fmt.Println("worker2 acquired while held:", ok, "(contention is (false, nil):", err == nil, ")")

	// Only the owner can release or extend.
	err = worker2.Release(ctx, key)
	fmt.Println("non-owner Release is ErrLeaseLost:", errors.Is(err, cache.ErrLeaseLost))
	ok, _ = worker2.Extend(ctx, key, time.Minute)
	fmt.Println("non-owner Extend:", ok)
	ok, _ = worker1.Extend(ctx, key, 10*time.Second)
	fmt.Println("owner Extend:", ok)

	// A session may acquire a given key once. Reuse is rejected so stale work can
	// never take over a lease it no longer owns; make a new session to retry.
	_, err = worker1.Acquire(ctx, key, time.Second)
	fmt.Println("session reuse is ErrLockSessionUsed:", errors.Is(err, cache.ErrLockSessionUsed))

	fmt.Println("owner Release:", worker1.Release(ctx, key))
	ok, _ = worker2.Acquire(ctx, key, 50*time.Millisecond)
	fmt.Println("worker2 acquired after release:", ok)

	// If the TTL runs out first, the lease is lost: Extend returns (false, nil) and
	// Release returns ErrLeaseLost. Work that outlives its lease must stop.
	expire(100 * time.Millisecond)
	ok, _ = worker2.Extend(ctx, key, time.Second)
	fmt.Println("Extend after expiry:", ok, "| Release:", errors.Is(worker2.Release(ctx, key), cache.ErrLeaseLost))

	_, err = cache.NewRedisLock(nil)
	fmt.Println("nil client rejected:", errors.Is(err, cache.ErrInvalidLock))

	// A lease does not fence work already running and is not consensus: make the
	// business write idempotent (unique key) or use a fencing token.
}

// =====================================================================
// 6. CONCURRENT MISSES
// =====================================================================

// inflight lets concurrent callers for one key share a single call. It is the idea
// behind golang.org/x/sync/singleflight, which is what production code should use
// (this keeps the example free of an extra direct dependency).
type inflight struct {
	mu    sync.Mutex
	calls map[string]*call
}

type call struct {
	done chan struct{}
	val  int
	err  error
}

func (f *inflight) do(key string, fn func() (int, error)) (int, error) {
	f.mu.Lock()
	if c, ok := f.calls[key]; ok { // someone is already loading this key: wait for them
		f.mu.Unlock()
		<-c.done
		return c.val, c.err
	}
	c := &call{done: make(chan struct{})}
	f.calls[key] = c
	f.mu.Unlock()

	c.val, c.err = fn()
	f.mu.Lock()
	delete(f.calls, key)
	f.mu.Unlock()
	close(c.done)
	return c.val, c.err
}

// GetOrSetJSON does not deduplicate: every goroutine that misses calls fetch, so a hot
// key that expires under load sends a burst of identical queries to the database.
// Guard the call in your application.
func runStampedeExample() {
	fmt.Println("\n--- 6. Concurrent misses ---")
	ctx := context.Background()
	mem, err := cache.NewMemoryCache(16 << 20)
	if err != nil {
		fmt.Println("init:", err)
		return
	}
	defer closeCache(mem)

	run := func(guard func(fetch func() (int, error)) (int, error)) int32 {
		_ = mem.Clear(ctx)
		var calls atomic.Int32
		var wg sync.WaitGroup
		for range 20 {
			wg.Go(func() {
				_, _ = guard(func() (int, error) {
					calls.Add(1)
					time.Sleep(20 * time.Millisecond) // a slow database query
					return 1, nil
				})
			})
		}
		wg.Wait()
		return calls.Load()
	}

	plain := run(func(fetch func() (int, error)) (int, error) {
		return cache.GetOrSetJSON(ctx, mem, "hot", time.Minute, fetch)
	})
	fmt.Println("20 concurrent misses, fetch calls without a guard:", plain)

	// With a per-key guard the goroutines that arrive while the load is running share
	// its result. A mutex around GetOrSetJSON is not enough: Ristretto admits the
	// stored value asynchronously, so a caller that runs right after can still miss.
	guard := &inflight{calls: map[string]*call{}}
	guarded := run(func(fetch func() (int, error)) (int, error) {
		return guard.do("hot", func() (int, error) {
			return cache.GetOrSetJSON(ctx, mem, "hot", time.Minute, fetch)
		})
	})
	fmt.Println("fetch calls with a per-key guard:", guarded)
}
