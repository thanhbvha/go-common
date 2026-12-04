package eventbus

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

const (
	stateNew      int32 = 0
	stateRunning  int32 = 1
	stateStopping int32 = 2
	stateStopped  int32 = 3
	stateStarting int32 = 4

	maxConsecutiveConsumerPanics  = 5
	maxConsecutiveSessionFailures = 5
)

type engine struct {
	cfg             Config
	transport       transport.Transport
	codec           *Codec
	handlers        map[string]Handler
	subscribers     map[string]map[string]Handler
	taskTopologies  map[string]Topology
	eventTopologies map[string]Topology
	subTopologies   map[string]map[string]Topology
	controls        map[consumerKey]*consumerControl
	policies        map[consumerKey]*processingPolicy

	state        int32
	ctx          context.Context // intake context: polling, reconnect, provisioning
	cancel       context.CancelFunc
	workerCtx    context.Context
	workerCancel context.CancelFunc
	wg           sync.WaitGroup
	mu           sync.RWMutex
	operationMu  sync.RWMutex
	startDone    chan struct{}
	stopDone     chan struct{}
	stopErr      error
	panicCount   atomic.Uint64
	degraded     atomic.Bool
	// abandonedTotal counts handler goroutines abandoned this session (monotonic).
	abandonedTotal atomic.Int64
	// abandonedActive is the gauge of goroutines currently running past their grace period.
	abandonedActive atomic.Int64

	// csStore tracks per-consumer lifecycle state for Status/Ready.
	csStore consumerStateStore
}

func (e *engine) recordInfrastructurePanic() {
	e.panicCount.Add(1)
	e.degraded.Store(true)
}

func (e *engine) recoveredPanicCount() uint64 { return e.panicCount.Load() }

func (e *engine) isDegraded() bool { return e.degraded.Load() }

// abandonHandler is called when a handler goroutine exceeds its grace period.
// It increments the abandoned counters, stops the heartbeat via executionCancel
// (passed in), and marks the bus degraded when the per-consumer threshold is
// crossed. The active gauge is decremented when the goroutine finally exits.
func (e *engine) abandonHandler(jobType, jobID string, executionCancel context.CancelFunc) {
	e.abandonedTotal.Add(1)
	active := e.abandonedActive.Add(1)
	e.cfg.Logger.ErrorAsync("eventbus: handler abandoned (did not return after grace period)",
		"job_type", jobType,
		"job_id", jobID,
		"abandoned_active", active,
	)
	executionCancel() // stop heartbeat so broker redelivers
	if int(active) >= e.cfg.MaxAbandonedHandlers && e.cfg.MaxAbandonedHandlers > 0 {
		e.degraded.Store(true)
		e.cfg.Logger.ErrorAsync("eventbus: max abandoned handlers exceeded, bus degraded",
			"job_type", jobType,
			"active", active,
			"max", e.cfg.MaxAbandonedHandlers,
		)
	}
}

// abandonedHandlerExited decrements the active gauge when an abandoned goroutine finally returns.
func (e *engine) abandonedHandlerExited() { e.abandonedActive.Add(-1) }

func (e *engine) beginOperation() (func(), error) {
	e.operationMu.RLock()
	switch atomic.LoadInt32(&e.state) {
	case stateStopping, stateStopped:
		e.operationMu.RUnlock()
		return nil, ErrBusClosed
	default:
		return e.operationMu.RUnlock, nil
	}
}

func (e *engine) beginDeclaration() (func(), error) {
	release, err := e.beginOperation()
	if err != nil {
		return nil, err
	}
	if atomic.LoadInt32(&e.state) != stateNew {
		release()
		return nil, ErrAlreadyStarted
	}
	return release, nil
}

func lifecycleDeclarationError(state int32) error {
	if state == stateStopping || state == stateStopped {
		return ErrBusClosed
	}
	return ErrAlreadyStarted
}

func newEngine(cfg Config, t transport.Transport, codec *Codec) *engine {
	ctx, cancel := context.WithCancel(context.Background())
	workerCtx, workerCancel := context.WithCancel(context.Background())
	return &engine{
		cfg:             cfg,
		transport:       t,
		codec:           codec,
		handlers:        make(map[string]Handler),
		subscribers:     make(map[string]map[string]Handler),
		taskTopologies:  make(map[string]Topology),
		eventTopologies: make(map[string]Topology),
		subTopologies:   make(map[string]map[string]Topology),
		controls:        make(map[consumerKey]*consumerControl),
		policies:        make(map[consumerKey]*processingPolicy),
		state:           stateNew,
		ctx:             ctx,
		cancel:          cancel,
		workerCtx:       workerCtx,
		workerCancel:    workerCancel,
		csStore:         consumerStateStore{entries: make(map[consumerKey]*consumerStateEntry)},
	}
}

func payloadTooLargeError(size, limit int) error {
	return fmt.Errorf("%w: serialized envelope is %d bytes, maximum is %d", ErrPayloadTooLarge, size, limit)
}

// topologyLimits are the per-topology option overrides resolved once against
// the engine defaults. maxAttempts is 0 when the topology sets no override;
// callers choose their own fallback (publish uses Config.MaxAttempts, the
// consumer defers to the job).
type topologyLimits struct {
	concurrency     int
	prefetch        int
	maxAttempts     int
	maxPayloadBytes int
	processTimeout  time.Duration
}

func (e *engine) topologyLimits(topo Topology) topologyLimits {
	limits := topologyLimits{
		concurrency:     e.cfg.Concurrency,
		prefetch:        e.cfg.Prefetch,
		maxPayloadBytes: e.cfg.MaxPayloadBytes,
		processTimeout:  e.cfg.ProcessTimeout,
	}
	if val, ok := topo.Options["eventbus.process_timeout"].(time.Duration); ok && val > 0 {
		limits.processTimeout = val
	}
	if val, ok := topo.Options["eventbus.concurrency"].(int); ok && val > 0 {
		limits.concurrency = val
	}
	if val, ok := topo.Options["eventbus.prefetch"].(int); ok && val > 0 {
		limits.prefetch = val
	}
	if val, ok := topo.Options["eventbus.max_attempts"].(int); ok && val > 0 {
		limits.maxAttempts = val
	}
	if val, ok := topo.Options["eventbus.max_payload_bytes"].(int); ok && val > 0 {
		limits.maxPayloadBytes = val
	}
	return limits
}

// limitsFor resolves the limits of the topology a consumer is bound to.
func (e *engine) limitsFor(key consumerKey) topologyLimits {
	e.mu.RLock()
	var topo Topology
	if key.kind == TaskTopology {
		topo = e.taskTopologies[key.name]
	} else if subscribers := e.subTopologies[key.name]; subscribers != nil {
		topo = subscribers[key.group]
	}
	e.mu.RUnlock()
	return e.topologyLimits(topo)
}
