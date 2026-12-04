package ratelimit

import (
	"sync"
	"time"
)

// denyKey includes the policy so a cached denial never outlives a policy change.
type denyKey struct {
	key    string
	limit  int
	window time.Duration
}

// denyCache remembers exhausted keys until their window resets. In a fixed
// window an exhausted key stays denied until its TTL ends, so repeat requests
// need not reach Redis. It is bounded so a flood of distinct keys cannot grow it.
type denyCache struct {
	mu        sync.Mutex
	max       int
	until     map[denyKey]time.Time
	lastSweep time.Time
}

func newDenyCache(max int) *denyCache {
	return &denyCache{max: max, until: make(map[denyKey]time.Time)}
}

// get returns the time left in the cached denial, or false when none is active.
func (c *denyCache) get(k denyKey, now time.Time) (time.Duration, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	end, ok := c.until[k]
	if !ok {
		return 0, false
	}
	if !end.After(now) {
		delete(c.until, k)
		return 0, false
	}
	return end.Sub(now), true
}

// put records a denial lasting d. When full it drops expired entries (at most
// once a second, so a flood of live keys cannot make every call O(n)) and, if
// still full, skips caching: the request is simply checked in Redis next time.
func (c *denyCache) put(k denyKey, d time.Duration, now time.Time) {
	if d <= 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, exists := c.until[k]; !exists && len(c.until) >= c.max {
		if now.Sub(c.lastSweep) < time.Second {
			return
		}
		c.lastSweep = now
		for key, end := range c.until {
			if !end.After(now) {
				delete(c.until, key)
			}
		}
		if len(c.until) >= c.max {
			return
		}
	}
	c.until[k] = now.Add(d)
}
