package auth

import (
	"context"
	"errors"
	"sync"
	"time"
)

// KeyLoader returns the full keyring and the active key ID, for example by
// reading environment variables, a mounted secret file, Vault or a KMS.
type KeyLoader func(ctx context.Context) (activeID string, keys map[string][]byte, err error)

// ReloadableKeyProvider rotates keys without a restart. It serves a cached
// immutable keyring and reloads it at most once per TTL, so a slow or remote
// loader is never on the per-request path. Concurrent requests share one
// reload. If a reload fails the previous keyring keeps serving (so a secret
// store outage does not log everyone out); a failure with no keyring yet is
// returned to the caller.
type ReloadableKeyProvider struct {
	load KeyLoader
	ttl  time.Duration
	now  func() time.Time

	mu       sync.Mutex
	ring     *StaticKeyProvider
	loadedAt time.Time
}

// NewReloadableKeyProvider loads the keyring once up front (so bad config fails
// at startup) and then refreshes it every ttl. A new key must be published to
// the loader ttl before it becomes the active key, so every instance can already
// verify it.
func NewReloadableKeyProvider(ctx context.Context, load KeyLoader, ttl time.Duration) (*ReloadableKeyProvider, error) {
	if load == nil || ttl <= 0 {
		return nil, ErrInvalidKey
	}
	p := &ReloadableKeyProvider{load: load, ttl: ttl, now: time.Now}
	if _, err := p.current(ctx); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *ReloadableKeyProvider) current(ctx context.Context) (*StaticKeyProvider, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ring != nil && p.now().Sub(p.loadedAt) < p.ttl {
		return p.ring, nil
	}
	activeID, keys, err := p.load(ctx)
	if err == nil {
		var ring *StaticKeyProvider
		if ring, err = NewStaticKeyProvider(activeID, keys); err == nil {
			p.ring, p.loadedAt = ring, p.now()
			return ring, nil
		}
	}
	if p.ring == nil {
		return nil, err
	}
	// Keep the last good keyring but retry no sooner than a quarter TTL, so a
	// dead backend is not hit by every request.
	p.loadedAt = p.now().Add(-p.ttl + p.ttl/4)
	return p.ring, nil
}

func (p *ReloadableKeyProvider) CurrentKey(ctx context.Context) (KeyMaterial, error) {
	if p == nil {
		return KeyMaterial{}, errors.New("auth: key provider is nil")
	}
	ring, err := p.current(ctx)
	if err != nil {
		return KeyMaterial{}, err
	}
	return ring.CurrentKey(ctx)
}

func (p *ReloadableKeyProvider) Key(ctx context.Context, keyID string) ([]byte, error) {
	if p == nil {
		return nil, errors.New("auth: key provider is nil")
	}
	ring, err := p.current(ctx)
	if err != nil {
		return nil, err
	}
	return ring.Key(ctx, keyID)
}
