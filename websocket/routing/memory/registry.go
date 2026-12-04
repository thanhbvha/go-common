package memory

import (
	"context"
	"sort"
	"sync"
	"time"

	"github.com/thanhbvha/go-common/v2/websocket/routing"
)

type userKey struct{ tenant, user string }
type roomKey struct{ tenant, room string }

// member includes the generation so cleanup of an old session never removes the
// room membership of its replacement.
type member struct{ node, user, session, generation string }

func memberOf(l routing.Location) member {
	return member{l.NodeID, l.UserID, l.SessionID, l.Generation}
}

// Registry is an in-process routing.SessionRegistry with the same lease,
// generation-fencing, per-user limit and tenant-isolation rules as the Redis one.
type Registry struct {
	mu          sync.Mutex
	now         func() time.Time
	maxSessions int
	users       map[userKey]map[string]routing.Location // by session ID
	rooms       map[roomKey]map[member]time.Time        // member -> lease expiry
}

var (
	_ routing.SessionRegistry     = (*Registry)(nil)
	_ routing.SessionLeaseRenewer = (*Registry)(nil)
	_ routing.SessionRemover      = (*Registry)(nil)
	_ routing.RoomLeaseRenewer    = (*Registry)(nil)
)

// InProcess lets ValidateProduction refuse this registry for a cluster.
func (*Registry) InProcess() bool { return true }

type RegistryOption func(*Registry)

// WithMaxSessionsPerUser bounds sessions per tenant/user (default 1000).
func WithMaxSessionsPerUser(n int) RegistryOption {
	return func(r *Registry) {
		if n > 0 {
			r.maxSessions = n
		}
	}
}

func NewRegistry(options ...RegistryOption) *Registry {
	r := &Registry{
		now:         time.Now,
		maxSessions: 1000,
		users:       make(map[userKey]map[string]routing.Location),
		rooms:       make(map[roomKey]map[member]time.Time),
	}
	for _, opt := range options {
		opt(r)
	}
	return r
}

func valid(l routing.Location, ttl time.Duration) error {
	if !l.Valid() || ttl < time.Millisecond {
		return routing.ErrInvalid
	}
	return nil
}

// sessions returns the user's session map, creating it when absent. Caller holds r.mu.
func (r *Registry) sessions(l routing.Location) map[string]routing.Location {
	k := userKey{l.TenantID, l.UserID}
	if r.users[k] == nil {
		r.users[k] = make(map[string]routing.Location)
	}
	return r.users[k]
}

// dropEmpty keeps the user map from growing with idle users. Caller holds r.mu.
func (r *Registry) dropEmpty(k userKey) {
	if len(r.users[k]) == 0 {
		delete(r.users, k)
	}
}

func (r *Registry) Register(ctx context.Context, l routing.Location, ttl time.Duration) (routing.Location, error) {
	if err := ctx.Err(); err != nil {
		return l, err
	}
	if err := valid(l, ttl); err != nil {
		return l, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	l.ExpiresAt = now.Add(ttl)
	sessions := r.sessions(l)
	old, exists := sessions[l.SessionID]
	replacing := exists && old.ExpiresAt.After(now)
	if exists && !replacing {
		delete(sessions, l.SessionID)
	}
	if !replacing && len(sessions) >= r.maxSessions {
		for id, s := range sessions {
			if !s.ExpiresAt.After(now) {
				delete(sessions, id)
			}
		}
		if len(sessions) >= r.maxSessions {
			r.dropEmpty(userKey{l.TenantID, l.UserID})
			return l, routing.ErrCapacity
		}
	}
	sessions[l.SessionID] = l
	return l, nil
}

func (r *Registry) Renew(ctx context.Context, ls []routing.Location, ttl time.Duration) error {
	if ttl < time.Millisecond {
		return routing.ErrInvalid
	}
	var first error
	for _, res := range r.RenewBatch(ctx, ls, ttl) {
		if res.Err != nil {
			first = res.Err
			break
		}
	}
	if first == nil {
		first = ctx.Err()
	}
	return first
}

func (r *Registry) RenewBatch(ctx context.Context, ls []routing.Location, ttl time.Duration) []routing.RenewResult {
	results := make([]routing.RenewResult, len(ls))
	r.mu.Lock()
	defer r.mu.Unlock()
	for i, l := range ls {
		results[i].Location = l
		if err := ctx.Err(); err != nil {
			results[i].Err = err
			continue
		}
		if err := valid(l, ttl); err != nil {
			results[i].Err = err
			continue
		}
		sessions := r.sessions(l)
		old, exists := sessions[l.SessionID]
		switch {
		case exists && old.Generation != l.Generation:
			results[i].Err = routing.ErrStale
		case !exists && len(sessions) >= r.maxSessions:
			results[i].Err = routing.ErrCapacity
		default:
			l.ExpiresAt = r.now().Add(ttl)
			sessions[l.SessionID] = l
		}
		r.dropEmpty(userKey{l.TenantID, l.UserID})
	}
	return results
}

// removeLocked deletes the session only if the generation still matches.
func (r *Registry) removeLocked(l routing.Location) {
	k := userKey{l.TenantID, l.UserID}
	if old, ok := r.users[k][l.SessionID]; ok && old.Generation == l.Generation {
		delete(r.users[k], l.SessionID)
		r.dropEmpty(k)
	}
}

func (r *Registry) Remove(ctx context.Context, l routing.Location) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !l.Valid() {
		return routing.ErrInvalid
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.removeLocked(l)
	return nil
}

func (r *Registry) RemoveSession(ctx context.Context, l routing.Location, rooms []string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !l.Valid() {
		return routing.ErrInvalid
	}
	for _, room := range rooms {
		if room == "" {
			return routing.ErrInvalid
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.removeLocked(l)
	for _, room := range rooms {
		r.leaveLocked(l, room)
	}
	return nil
}

func (r *Registry) Resolve(ctx context.Context, tenant, user, session string) ([]routing.Location, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if tenant == "" || user == "" {
		return nil, routing.ErrInvalid
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	k := userKey{tenant, user}
	now := r.now()
	result := []routing.Location{}
	for id, l := range r.users[k] {
		if session != "" && id != session {
			continue
		}
		if !l.ExpiresAt.After(now) {
			delete(r.users[k], id)
			continue
		}
		result = append(result, l)
	}
	r.dropEmpty(k)
	sort.Slice(result, func(i, j int) bool { return result[i].SessionID < result[j].SessionID })
	return result, nil
}

// joinLocked requires a live session with the same generation, like the Redis script.
func (r *Registry) joinLocked(l routing.Location, room string, ttl time.Duration) error {
	if err := valid(l, ttl); err != nil {
		return err
	}
	if room == "" {
		return routing.ErrInvalid
	}
	now := r.now()
	cur, ok := r.users[userKey{l.TenantID, l.UserID}][l.SessionID]
	if !ok || cur.Generation != l.Generation || !cur.ExpiresAt.After(now) {
		return routing.ErrStale
	}
	k := roomKey{l.TenantID, room}
	if r.rooms[k] == nil {
		r.rooms[k] = make(map[member]time.Time)
	}
	r.rooms[k][memberOf(l)] = now.Add(ttl)
	return nil
}

func (r *Registry) JoinRoom(ctx context.Context, l routing.Location, room string, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.joinLocked(l, room, ttl)
}

func (r *Registry) leaveLocked(l routing.Location, room string) {
	k := roomKey{l.TenantID, room}
	delete(r.rooms[k], memberOf(l))
	if len(r.rooms[k]) == 0 {
		delete(r.rooms, k)
	}
}

func (r *Registry) LeaveRoom(ctx context.Context, l routing.Location, room string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !l.Valid() || room == "" {
		return routing.ErrInvalid
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.leaveLocked(l, room)
	return nil
}

func (r *Registry) ResolveRoom(ctx context.Context, tenant, room string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if tenant == "" || room == "" {
		return nil, routing.ErrInvalid
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	k := roomKey{tenant, room}
	now := r.now()
	seen := map[string]struct{}{}
	nodes := []string{}
	for m, until := range r.rooms[k] {
		if !until.After(now) {
			delete(r.rooms[k], m)
			continue
		}
		if _, ok := seen[m.node]; !ok {
			seen[m.node] = struct{}{}
			nodes = append(nodes, m.node)
		}
	}
	if len(r.rooms[k]) == 0 {
		delete(r.rooms, k)
	}
	sort.Strings(nodes)
	return nodes, nil
}

func (r *Registry) RenewRooms(ctx context.Context, rooms []routing.RoomMembership, ttl time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, m := range rooms {
		if err := r.joinLocked(m.Location, m.RoomID, ttl); err != nil {
			return err
		}
	}
	return nil
}
