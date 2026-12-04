package auth

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrInvalidRefreshToken = errors.New("auth: invalid refresh token or session")
	ErrRefreshReplay       = errors.New("auth: refresh token replay; session revoked")
	ErrSessionExhausted    = errors.New("auth: session rotation budget exhausted; sign in again")
)

const (
	// usedHistory is how many consumed refresh digests a session remembers. The
	// hash therefore has a fixed size however often the session rotates.
	usedHistory         = 8
	defaultGracePeriod  = 10 * time.Second
	maxGracePeriod      = time.Minute
	maxSubjectLength    = 1024
	subjectIndexKeyName = "subject:"
)

// RefreshSession contains the only plaintext copy of a newly generated refresh
// token. Never log this value. ExpiresAt is an absolute session lifetime; rotation
// does not extend it. Bind ID to access tokens to enforce session revocation.
type RefreshSession struct {
	ID           string
	Subject      string
	RefreshToken string
	ExpiresAt    time.Time
}

// SessionInfo describes one live session of a subject.
type SessionInfo struct {
	ID        string
	ExpiresAt time.Time
}

// SessionStore owns refresh credentials independently from JWT signing.
// RedisSessionStore additionally offers RevokeSubject and ListSessions.
type SessionStore interface {
	Create(context.Context, string, time.Duration) (*RefreshSession, error)
	Rotate(context.Context, string, string) (*RefreshSession, error)
	Revoke(context.Context, string) error
	IsRevoked(context.Context, string) (bool, error)
}

type SessionStoreOptions struct {
	Redis     redis.UniversalClient
	Namespace string
	// MaxRotations caps how many times one session may rotate before the user
	// must sign in again. Zero means unlimited: the session still ends at its
	// absolute expiry, and its Redis hash does not grow with each rotation.
	MaxRotations int
	// GracePeriod is how long after a rotation the superseded refresh token is
	// still accepted, so a retried request or a parallel tab does not log the
	// user out. Zero uses 10s; a negative value disables it (any reuse of a
	// consumed token revokes the session). Beyond this window, reuse of one of
	// the last 8 consumed tokens revokes the session; older tokens are
	// rejected as invalid without revoking it.
	GracePeriod time.Duration
	// MaxSessionsPerSubject limits concurrent sessions per subject. Zero means
	// unlimited. When exceeded, the sessions expiring soonest are revoked.
	MaxSessionsPerSubject int
}

type RedisSessionStore struct {
	client       redis.UniversalClient
	prefix       string
	maxRotations int
	graceMillis  int64
	maxSessions  int
}

func NewRedisSessionStore(opts SessionStoreOptions) (*RedisSessionStore, error) {
	if opts.Redis == nil || (reflect.ValueOf(opts.Redis).Kind() == reflect.Ptr && reflect.ValueOf(opts.Redis).IsNil()) {
		return nil, ErrRedisNotConfigured
	}
	if strings.TrimSpace(opts.Namespace) == "" || strings.ContainsAny(opts.Namespace, "{}") {
		return nil, errors.New("auth: session namespace is required and must not contain braces")
	}
	if opts.MaxRotations < 0 {
		return nil, errors.New("auth: session rotation budget must not be negative")
	}
	if opts.MaxSessionsPerSubject < 0 {
		return nil, errors.New("auth: session limit per subject must not be negative")
	}
	grace := opts.GracePeriod
	switch {
	case grace == 0:
		grace = defaultGracePeriod
	case grace < 0:
		grace = 0
	case grace > maxGracePeriod:
		return nil, errors.New("auth: session grace period must not exceed one minute")
	}
	return &RedisSessionStore{
		client:       opts.Redis,
		prefix:       opts.Namespace + ":session:",
		maxRotations: opts.MaxRotations,
		graceMillis:  grace.Milliseconds(),
		maxSessions:  opts.MaxSessionsPerSubject,
	}, nil
}

const createSessionScript = `
if redis.call('EXISTS',KEYS[1]) == 1 then return {0} end
local now = redis.call('TIME')
local expiry = tonumber(now[1])*1000 + math.floor(tonumber(now[2])/1000) + tonumber(ARGV[3])
redis.call('HSET',KEYS[1],'subject',ARGV[1],'current',ARGV[2],'state','active','rotations','0','limit',ARGV[4],'expires_at',expiry)
redis.call('PEXPIREAT',KEYS[1],expiry)
return {1,expiry}
`

// rotateSessionScript accepts the current token, or a consumed one within the
// grace window; the latter keeps the session alive but supersedes whatever
// token was current. Reusing a consumed token after the window revokes the
// session. 'used' holds "digest@ms" pairs, newest first, capped at ARGV[4].
const rotateSessionScript = `
if redis.call('HGET',KEYS[1],'state') ~= 'active' then return {0} end
if redis.call('PTTL',KEYS[1]) <= 0 then return {0} end
local t = redis.call('TIME')
local now = tonumber(t[1])*1000 + math.floor(tonumber(t[2])/1000)
local current = redis.call('HGET',KEYS[1],'current')
local used = redis.call('HGET',KEYS[1],'used') or ''
if current ~= ARGV[1] then
 local at = nil
 for d, ms in string.gmatch(used, '(%x+)@(%d+)') do
  if d == ARGV[1] then at = tonumber(ms) break end
 end
 if at == nil then return {0} end
 if tonumber(ARGV[3]) <= 0 or now - at > tonumber(ARGV[3]) then
  redis.call('HSET',KEYS[1],'state','revoked')
  redis.call('HDEL',KEYS[1],'current')
  return {-1}
 end
end
local rotations = tonumber(redis.call('HGET',KEYS[1],'rotations'))
local limit = tonumber(redis.call('HGET',KEYS[1],'limit'))
if limit > 0 and rotations >= limit then
 redis.call('HSET',KEYS[1],'state','revoked')
 redis.call('HDEL',KEYS[1],'current')
 return {-2}
end
local entries = {current..'@'..now}
for d, ms in string.gmatch(used, '(%x+)@(%d+)') do
 if #entries >= tonumber(ARGV[4]) then break end
 entries[#entries+1] = d..'@'..ms
end
redis.call('HSET',KEYS[1],'used',table.concat(entries,','),'current',ARGV[2],'rotations',rotations+1)
return {1,redis.call('HGET',KEYS[1],'subject'),tonumber(redis.call('HGET',KEYS[1],'expires_at'))}
`

const revokeSessionScript = `
if redis.call('EXISTS',KEYS[1]) == 1 then
 redis.call('HSET',KEYS[1],'state','revoked')
 redis.call('HDEL',KEYS[1],'current')
end
return 1
`

// indexSessionScript records a session under its subject (a zset scored by
// expiry) and returns the sessions evicted to respect the per-subject limit.
// The new session is never evicted.
const indexSessionScript = `
local t = redis.call('TIME')
local now = tonumber(t[1])*1000 + math.floor(tonumber(t[2])/1000)
redis.call('ZREMRANGEBYSCORE',KEYS[1],'-inf',now)
local evicted = {}
local max = tonumber(ARGV[3])
if max > 0 then
 local over = redis.call('ZCARD',KEYS[1]) - (max - 1)
 if over > 0 then
  evicted = redis.call('ZRANGE',KEYS[1],0,over-1)
  redis.call('ZREMRANGEBYRANK',KEYS[1],0,over-1)
 end
end
redis.call('ZADD',KEYS[1],ARGV[2],ARGV[1])
local top = redis.call('ZREVRANGE',KEYS[1],0,0,'WITHSCORES')
redis.call('PEXPIREAT',KEYS[1],top[2])
return evicted
`

func randomHex(size int) (string, error) {
	value := make([]byte, size)
	if _, err := rand.Read(value); err != nil {
		return "", err
	}
	return hex.EncodeToString(value), nil
}

// digestToken hashes a refresh token or revocation ID so plaintext is never a Redis key or value.
func digestToken(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])
}

func (s *RedisSessionStore) key(id string) (string, error) {
	if len(id) != 32 {
		return "", ErrInvalidRefreshToken
	}
	decoded, err := hex.DecodeString(id)
	if err != nil || len(decoded) != 16 || strings.ToLower(id) != id {
		return "", ErrInvalidRefreshToken
	}
	// One hash per session; the explicit hash tag also supports future atomic
	// operations within the same Redis Cluster slot without embedding user input.
	return s.prefix + "{" + id + "}", nil
}

// subjectKey is a separate key (and Cluster slot) from the session hashes, so
// it is only ever touched by single-key scripts.
func (s *RedisSessionStore) subjectKey(subject string) string {
	return s.prefix + subjectIndexKeyName + digestToken(subject)
}

// backendErr marks a Redis or reply-format failure as a dependency failure, so
// callers (and HTTPStatus) answer 503 rather than treating it as a bad credential.
func backendErr(op string, err error) error {
	return fmt.Errorf("auth: %s: %w", op, classifyRevocationError(err))
}

func malformed(op string) error {
	return fmt.Errorf("auth: %s: %w: malformed reply", op, ErrAuthBackendUnavailable)
}

func validSubject(subject string) bool {
	return strings.TrimSpace(subject) != "" && len(subject) <= maxSubjectLength
}

func (s *RedisSessionStore) Create(ctx context.Context, subject string, ttl time.Duration) (*RefreshSession, error) {
	if !validSubject(subject) {
		return nil, ErrInvalidIdentity
	}
	if ttl < time.Millisecond || ttl%time.Millisecond != 0 {
		return nil, ErrInvalidDuration
	}
	for range 3 {
		id, err := randomHex(16)
		if err != nil {
			return nil, err
		}
		token, err := randomHex(32)
		if err != nil {
			return nil, err
		}
		key, _ := s.key(id)
		values, err := s.client.Eval(ctx, createSessionScript, []string{key}, subject, digestToken(token), ttl.Milliseconds(), s.maxRotations).Slice()
		if err != nil {
			return nil, backendErr("create session", err)
		}

		if len(values) == 1 && values[0] == int64(0) {
			continue
		}
		if len(values) != 2 || values[0] != int64(1) {
			return nil, malformed("create session")
		}
		expiry, ok := values[1].(int64)
		if !ok || expiry <= 0 {
			return nil, malformed("create session")
		}
		if err := s.index(ctx, subject, id, expiry); err != nil {
			// An unindexed session could not be revoked by subject: fail closed.
			_ = s.Revoke(context.WithoutCancel(ctx), id)
			return nil, err
		}
		return &RefreshSession{ID: id, Subject: subject, RefreshToken: token, ExpiresAt: time.UnixMilli(expiry)}, nil
	}
	return nil, errors.New("auth: could not allocate a session identity")
}

func (s *RedisSessionStore) index(ctx context.Context, subject, id string, expiry int64) error {
	evicted, err := s.client.Eval(ctx, indexSessionScript, []string{s.subjectKey(subject)}, id, expiry, s.maxSessions).StringSlice()
	if err != nil {
		return backendErr("index session", err)
	}
	for _, old := range evicted {
		if err := s.Revoke(ctx, old); err != nil {
			return err
		}
	}
	return nil
}

func (s *RedisSessionStore) Rotate(ctx context.Context, id, token string) (*RefreshSession, error) {
	key, err := s.key(id)
	if err != nil {
		return nil, err
	}
	if len(token) != 64 {
		return nil, ErrInvalidRefreshToken
	}
	if _, err := hex.DecodeString(token); err != nil {
		return nil, ErrInvalidRefreshToken
	}
	replacement, err := randomHex(32)
	if err != nil {
		return nil, err
	}
	values, err := s.client.Eval(ctx, rotateSessionScript, []string{key}, digestToken(token), digestToken(replacement), s.graceMillis, usedHistory).Slice()
	if err != nil {
		return nil, backendErr("rotate session", err)
	}
	if len(values) == 0 {
		return nil, malformed("rotate session")
	}
	code, ok := values[0].(int64)
	if !ok {
		return nil, malformed("rotate session")
	}
	switch code {
	case -1:
		return nil, ErrRefreshReplay
	case -2:
		return nil, ErrSessionExhausted
	case 1:
		if len(values) != 3 {
			return nil, malformed("rotate session")
		}
		subject, subjectOK := values[1].(string)
		expiry, expiryOK := values[2].(int64)
		if !subjectOK || !expiryOK || expiry <= 0 {
			return nil, malformed("rotate session")
		}
		return &RefreshSession{ID: id, Subject: subject, RefreshToken: replacement, ExpiresAt: time.UnixMilli(expiry)}, nil
	default:
		return nil, ErrInvalidRefreshToken
	}
}

func (s *RedisSessionStore) Revoke(ctx context.Context, id string) error {
	key, err := s.key(id)
	if err != nil {
		return err
	}
	if err := s.client.Eval(ctx, revokeSessionScript, []string{key}).Err(); err != nil {
		return backendErr("revoke session", err)
	}
	return nil
}

// RevokeSubject revokes every session of a subject, for example after a
// password change or account lock. Access tokens bound to those sessions with
// RevocationBySession are rejected on their next use.
func (s *RedisSessionStore) RevokeSubject(ctx context.Context, subject string) error {
	if !validSubject(subject) {
		return ErrInvalidIdentity
	}
	index := s.subjectKey(subject)
	ids, err := s.client.ZRange(ctx, index, 0, -1).Result()
	if err != nil {
		return backendErr("list sessions", err)
	}
	for _, id := range ids {
		if err := s.Revoke(ctx, id); err != nil {
			return err
		}
	}
	if len(ids) > 0 {
		// ZRem only what was revoked: a session created meanwhile stays indexed.
		members := make([]any, len(ids))
		for i, id := range ids {
			members[i] = id
		}
		if err := s.client.ZRem(ctx, index, members...).Err(); err != nil {
			return backendErr("prune sessions", err)
		}
	}
	return nil
}

// ListSessions returns the active sessions of a subject, e.g. for a "your
// devices" screen.
func (s *RedisSessionStore) ListSessions(ctx context.Context, subject string) ([]SessionInfo, error) {
	if !validSubject(subject) {
		return nil, ErrInvalidIdentity
	}
	index := s.subjectKey(subject)
	ids, err := s.client.ZRange(ctx, index, 0, -1).Result()
	if err != nil {
		return nil, backendErr("list sessions", err)
	}
	sessions := make([]SessionInfo, 0, len(ids))
	var dead []any
	for _, id := range ids {
		key, err := s.key(id)
		if err != nil {
			dead = append(dead, id)
			continue
		}
		fields, err := s.client.HMGet(ctx, key, "state", "expires_at").Result()
		if err != nil {
			return nil, backendErr("list sessions", err)
		}
		state, _ := fields[0].(string)
		expiresAt, _ := fields[1].(string)
		var millis int64
		if _, scanErr := fmt.Sscan(expiresAt, &millis); state != "active" || scanErr != nil {
			dead = append(dead, id)
			continue
		}
		sessions = append(sessions, SessionInfo{ID: id, ExpiresAt: time.UnixMilli(millis)})
	}
	if len(dead) > 0 {
		_ = s.client.ZRem(ctx, index, dead...).Err() // best-effort pruning of revoked/expired entries
	}
	return sessions, nil
}

// IsRevoked also reports unknown/expired sessions as revoked, and propagates
// backend errors. Manager, EncryptedManager and GenericManager can use this
// with RevocationBySession (or a TokenID extractor returning the session ID)
// so revoking a session also rejects its access tokens.
func (s *RedisSessionStore) IsRevoked(ctx context.Context, id string) (bool, error) {
	key, err := s.key(id)
	if err != nil {
		return true, err
	}
	state, err := s.client.HGet(ctx, key, "state").Result()
	if errors.Is(err, redis.Nil) {
		return true, nil
	}
	if err != nil {
		return true, classifyRevocationError(err)
	}
	return state != "active", nil
}
