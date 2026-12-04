package ratelimit

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// redisFixedWindowLimiter implements a Fixed Window Rate Limiter using Redis.
// It uses a Lua script to ensure atomic increment and TTL setting.
type redisFixedWindowLimiter struct {
	client redis.UniversalClient
	prefix string
	deny   *denyCache // nil unless WithDenyCache is set
}

// LimiterOption customizes NewRedisLimiter.
type LimiterOption func(*redisFixedWindowLimiter) error

// WithDenyCache keeps up to maxEntries exhausted keys in process memory until
// their window resets, so a flood from one key is rejected without a Redis
// round trip. Trade-off: a quota key deleted or reset in Redis keeps being
// denied by this process until the cached window ends. Caching is per process.
func WithDenyCache(maxEntries int) LimiterOption {
	return func(l *redisFixedWindowLimiter) error {
		if maxEntries <= 0 {
			return errors.New("ratelimit: deny cache size must be positive")
		}
		l.deny = newDenyCache(maxEntries)
		return nil
	}
}

// NewRedisLimiter creates a new Redis-based Limiter.
func NewRedisLimiter(client redis.UniversalClient, prefix string, opts ...LimiterOption) (Limiter, error) {
	if isNil(client) {
		return nil, errors.New("ratelimit: redis client is required")
	}
	if prefix == "" {
		prefix = "ratelimit"
	}
	l := &redisFixedWindowLimiter{
		client: client,
		prefix: prefix,
	}
	for _, opt := range opts {
		if err := opt(l); err != nil {
			return nil, err
		}
	}
	return l, nil
}

// Lua script for atomic fixed-window rate limiting.
// KEYS[1] = key
// ARGV[1] = limit
// ARGV[2] = window (milliseconds)
const fixedWindowScript = `
local key = KEYS[1]
local limit = tonumber(ARGV[1])
local window = tonumber(ARGV[2])

local current = redis.call("GET", key)
if current and tonumber(current) >= limit then
	local ttl = redis.call("PTTL", key)
	-- A key that lost its TTL would block forever; restart its window.
	if ttl < 0 then
		redis.call("PEXPIRE", key, window)
		ttl = window
	end
	return {0, 0, ttl}
end

current = redis.call("INCR", key)
local ttl = redis.call("PTTL", key)

if current == 1 or ttl < 0 then
	redis.call("PEXPIRE", key, window)
	ttl = window
end

local remaining = limit - current
return {1, remaining, ttl}
`

// Script.Run uses EVALSHA and only uploads the source when Redis has no copy.
var fixedWindow = redis.NewScript(fixedWindowScript)

func (r *redisFixedWindowLimiter) Allow(ctx context.Context, key string, cfg Config) (*Result, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if strings.TrimSpace(key) == "" {
		return nil, errors.New("ratelimit: key is required")
	}
	fullKey := r.prefix + ":" + key

	var denied denyKey
	if r.deny != nil {
		denied = denyKey{fullKey, cfg.Limit, cfg.Window}
		if left, ok := r.deny.get(denied, time.Now()); ok {
			return &Result{ResetAfter: left}, nil
		}
	}

	res, err := fixedWindow.Run(ctx, r.client, []string{fullKey}, cfg.Limit, cfg.Window.Milliseconds()).Result()
	if err != nil {
		return nil, err
	}

	// Lua script returns {allowed (1 or 0), remaining, ttl_in_ms}
	vals, ok := res.([]interface{})
	if !ok || len(vals) < 3 {
		return nil, fmt.Errorf("ratelimit: unexpected response format from Redis script")
	}
	allowedVal, ok := vals[0].(int64)
	if !ok {
		return nil, fmt.Errorf("ratelimit: unexpected type for 'allowed' field in Redis response")
	}
	allowed := allowedVal == 1
	remaining, ok := vals[1].(int64)
	if !ok {
		return nil, fmt.Errorf("ratelimit: unexpected type for 'remaining' field in Redis response")
	}
	ttlMs, ok := vals[2].(int64)
	if !ok {
		return nil, fmt.Errorf("ratelimit: unexpected type for 'ttl' field in Redis response")
	}

	if ttlMs < 0 {
		return nil, errors.New("ratelimit: quota key has no valid expiry")
	}

	resetAfter := time.Duration(ttlMs) * time.Millisecond
	if r.deny != nil && !allowed {
		r.deny.put(denied, resetAfter, time.Now())
	}
	return &Result{
		Allowed:    allowed,
		Remaining:  int(remaining),
		ResetAfter: resetAfter,
	}, nil
}
