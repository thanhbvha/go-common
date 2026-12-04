package eventbus

import (
	"context"
	"sync"
	"time"
)

// ConsumerState is the lifecycle state of one consumer goroutine.
type ConsumerState int8

const (
	// ConsumerStarting: goroutine launched, first session not yet opened.
	ConsumerStarting ConsumerState = iota
	// ConsumerRunning: inside an active transport.Consume call.
	ConsumerRunning
	// ConsumerReconnecting: session ended, waiting before the next connect attempt.
	ConsumerReconnecting
	// ConsumerPaused: waiting for Resume due to explicit Pause call.
	ConsumerPaused
	// ConsumerStoppedPanicStorm: stopped permanently after too many consecutive panics.
	ConsumerStoppedPanicStorm
	// ConsumerStopped: stopped because the bus shut down or a supervisor panic
	// made the consumer inoperable.
	ConsumerStopped
)

func (s ConsumerState) String() string {
	switch s {
	case ConsumerStarting:
		return "starting"
	case ConsumerRunning:
		return "running"
	case ConsumerReconnecting:
		return "reconnecting"
	case ConsumerPaused:
		return "paused"
	case ConsumerStoppedPanicStorm:
		return "stopped_panic_storm"
	case ConsumerStopped:
		return "stopped"
	default:
		return "unknown"
	}
}

// ConsumerStatus is a point-in-time snapshot of one consumer goroutine.
type ConsumerStatus struct {
	Kind                TopologyKind
	Name                string
	Group               string
	State               ConsumerState
	ConsecutiveFailures int
	LastFailureCode     string
	LastSessionStart    time.Time
	Abandoned           int // abandoned handler goroutines for this consumer (from engine-wide counter)
}

// HealthReporter is an optional interface implemented by *bus.
// Use StatusOf / ReadyOf so callers do not need a type assertion.
type HealthReporter interface {
	// Status returns a snapshot of every registered consumer goroutine.
	Status(ctx context.Context) ([]ConsumerStatus, error)
	// Ready returns nil when all consumers are in running or paused state.
	// It fails with ErrBusDegraded if any consumer is in a stopped_* state,
	// or if any consumer has been reconnecting for longer than ReadyGrace.
	Ready(ctx context.Context) error
}

// StatusOf calls Status on b if it implements HealthReporter; otherwise
// returns ErrNotSupported.
func StatusOf(b Bus) ([]ConsumerStatus, error) {
	hr, ok := b.(HealthReporter)
	if !ok {
		return nil, ErrNotSupported
	}
	return hr.Status(context.Background())
}

// ReadyOf calls Ready on b if it implements HealthReporter; otherwise
// returns ErrNotSupported.
func ReadyOf(b Bus) error {
	hr, ok := b.(HealthReporter)
	if !ok {
		return ErrNotSupported
	}
	return hr.Ready(context.Background())
}

// consumerStateEntry holds mutable state for one consumer goroutine.
// All fields guarded by mu.
type consumerStateEntry struct {
	mu                  sync.Mutex
	kind                TopologyKind
	name, group         string
	state               ConsumerState
	consecutiveFailures int
	lastFailureCode     string
	lastSessionStart    time.Time
	// restartCh is signaled by RestartConsumer to unblock a consumer stopped
	// in stopped_panic_storm when PanicStormCooldown == 0.
	restartCh chan struct{}
	// readyCh is closed once when the consumer first reaches ConsumerRunning.
	// Later reconnects do not re-arm it; use Ready for the current state.
	readyCh   chan struct{}
	readyOnce sync.Once
}

func (e *consumerStateEntry) set(s ConsumerState) {
	e.mu.Lock()
	e.state = s
	e.mu.Unlock()
}

// closeReady ensures readyCh is closed exactly once. Called on any stopped
// path so that StartReady is not blocked forever when a consumer dies before
// reaching running.
func (e *consumerStateEntry) closeReady() {
	e.readyOnce.Do(func() { close(e.readyCh) })
}

func (e *consumerStateEntry) setRunning() {
	e.mu.Lock()
	e.state = ConsumerRunning
	e.lastSessionStart = time.Now()
	e.mu.Unlock()
	e.readyOnce.Do(func() { close(e.readyCh) })
}

func (e *consumerStateEntry) setReconnecting(failureCode string) {
	e.mu.Lock()
	e.state = ConsumerReconnecting
	if failureCode != "" {
		e.consecutiveFailures++
		e.lastFailureCode = failureCode
	}
	e.mu.Unlock()
}

func (e *consumerStateEntry) resetFailures() {
	e.mu.Lock()
	e.consecutiveFailures = 0
	e.lastFailureCode = ""
	e.mu.Unlock()
}

func (e *consumerStateEntry) snapshot(abandoned int) ConsumerStatus {
	e.mu.Lock()
	defer e.mu.Unlock()
	return ConsumerStatus{
		Kind:                e.kind,
		Name:                e.name,
		Group:               e.group,
		State:               e.state,
		ConsecutiveFailures: e.consecutiveFailures,
		LastFailureCode:     e.lastFailureCode,
		LastSessionStart:    e.lastSessionStart,
		Abandoned:           abandoned,
	}
}

// consumerStateStore holds the per-consumer state entries.
// Entries are written once at registration (launchConsumers) under engine.mu,
// then mutated concurrently by the consumer goroutines via the entry's own mu.
type consumerStateStore struct {
	mu      sync.RWMutex
	entries map[consumerKey]*consumerStateEntry
}

func (s *consumerStateStore) register(key consumerKey, kind TopologyKind, name, group string) *consumerStateEntry {
	e := &consumerStateEntry{kind: kind, name: name, group: group, state: ConsumerStarting, restartCh: make(chan struct{}, 1), readyCh: make(chan struct{})}
	s.mu.Lock()
	s.entries[key] = e
	s.mu.Unlock()
	return e
}

func (s *consumerStateStore) get(key consumerKey) *consumerStateEntry {
	s.mu.RLock()
	e := s.entries[key]
	s.mu.RUnlock()
	return e
}

func (s *consumerStateStore) all() []*consumerStateEntry {
	s.mu.RLock()
	out := make([]*consumerStateEntry, 0, len(s.entries))
	for _, e := range s.entries {
		out = append(out, e)
	}
	s.mu.RUnlock()
	return out
}
