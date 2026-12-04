//go:build integration

package chaos

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
	kafkadriver "github.com/thanhbvha/go-common/v2/eventbus/driver/kafka"
	natsdriver "github.com/thanhbvha/go-common/v2/eventbus/driver/nats"
	redisdriver "github.com/thanhbvha/go-common/v2/eventbus/driver/redis"
	"github.com/thanhbvha/go-common/v2/examples/eventbus/internal/demo"
	"github.com/thanhbvha/go-common/v2/internal/perftest"
)

const taskName = "chaos_task"

// rig is the process under test: one bus on a real broker, one producer loop
// and one handler that feeds the ledger.
type rig struct {
	t      *testing.T
	fx     *fixture
	bus    eventbus.Bus
	rt     *demo.Runtime
	ledger *Ledger

	opts rigOptions

	publishErrs atomic.Uint64
	publishOK   atomic.Uint64
	lastAckNano atomic.Int64       // wall clock of the latest successful Publish
	maxPublish  atomic.Int64       // longest single Publish call in ns, failures included
	latency     perftest.Histogram // producer clock to handler entry, handled messages only
	publishLat  perftest.Histogram // successful Publish duration

	handlerDelay atomic.Int64 // nanoseconds every handler call works before returning
	hook         atomic.Pointer[hookFn]

	// quiet is true while no fault is active and the last one ended long enough
	// ago for the backlog to drain. The quiet histograms are the steady-state SLO
	// numbers; the plain ones include the fault windows.
	quiet         atomic.Bool
	latencyQuiet  perftest.Histogram
	publishQuiet  perftest.Histogram
	publishQuietN atomic.Uint64
	stopProducer  atomic.Bool
	producers     sync.WaitGroup
}

type rigOptions struct {
	capacity    int           // ledger size
	payloadSize int           // bytes of padding
	concurrency int           // worker slots
	rate        float64       // messages per second per producer (0 = as fast as publish allows)
	producers   int           //
	process     time.Duration // ProcessTimeout
	grace       time.Duration // HandlerAbandonGrace
	maxAband    int           // MaxAbandonedHandlers
	maxAttempts int
	redisMaxDLQ int64
	topoOptions []eventbus.TopologyOption
	keyOf       func(seq uint64) string // concurrency key per message; nil = none
	cfg         func(*eventbus.Config)
	logger      eventbus.Logger
	reconnect   *eventbus.ReconnectConfig
}

func (o *rigOptions) defaults() {
	if o.capacity == 0 {
		o.capacity = 200_000
	}
	if o.concurrency == 0 {
		o.concurrency = 8
	}
	if o.producers == 0 {
		o.producers = 2
	}
	if o.process == 0 {
		o.process = 10 * time.Second
	}
	if o.grace == 0 {
		o.grace = 2 * time.Second
	}
	if o.maxAttempts == 0 {
		o.maxAttempts = 5
	}
}

// newRig opens a bus on fx and starts it. The caller starts the producers.
func newRig(t *testing.T, fx *fixture, o rigOptions) *rig {
	t.Helper()
	o.defaults()
	r := &rig{t: t, fx: fx, ledger: NewLedger(o.capacity), opts: o}

	cfg := demo.DefaultConfig()
	cfg.Driver = fx.driver
	cfg.Namespace = "chaos_" + strconv.FormatInt(time.Now().UnixNano(), 36)
	switch fx.driver {
	case "redis":
		cfg.RedisAddr = fx.addr
	case "nats":
		cfg.NATSURLs = "nats://" + fx.addr
	case "kafka":
		cfg.KafkaBrokers = fx.addr
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	rt, err := demo.OpenRuntime(ctx, cfg, demo.NewLoggerTo("chaos", io.Discard))
	if err != nil {
		t.Fatalf("open %s runtime: %v", fx.driver, err)
	}
	r.rt = rt

	bc := eventbus.DefaultConfig()
	bc.Namespace = cfg.Namespace
	bc.Concurrency, bc.Prefetch = o.concurrency, o.concurrency*2
	bc.MaxAttempts = o.maxAttempts
	bc.ProcessTimeout = o.process
	bc.HandlerAbandonGrace = o.grace
	bc.MaxAbandonedHandlers = o.maxAband
	bc.RetryPolicy = eventbus.ConstantBackoff{Delay: 200 * time.Millisecond}
	bc.SettleRetries = 2
	bc.ShutdownTimeout = 20 * time.Second
	bc.PublishTimeout = 15 * time.Second
	if o.reconnect != nil {
		bc.Reconnect = *o.reconnect
	}
	if o.logger != nil {
		bc.Logger = o.logger
	}
	if o.cfg != nil {
		o.cfg(&bc)
	}
	bus, err := eventbus.Open(bc, eventbus.WithTransport(rt.Transport))
	if err != nil {
		_ = rt.Close()
		t.Fatalf("open bus: %v", err)
	}
	r.bus = bus
	t.Cleanup(r.close)

	topo := []eventbus.TopologyOption{eventbus.WithConcurrency(o.concurrency), eventbus.WithPrefetch(o.concurrency * 2), eventbus.WithMaxAttempts(o.maxAttempts)}
	switch fx.driver {
	case "redis":
		topo = append(topo, redisdriver.WithBatchSize(int64(o.concurrency)), redisdriver.WithBlock(500*time.Millisecond), redisdriver.WithAckWait(15*time.Second))
		if o.redisMaxDLQ > 0 {
			topo = append(topo, redisdriver.WithMaxDLQEntries(o.redisMaxDLQ))
		}
	case "nats":
		topo = append(topo, natsdriver.WithAckWait(15*time.Second), natsdriver.WithBatchSize(o.concurrency), natsdriver.WithFetchTimeout(500*time.Millisecond))
	case "kafka":
		topo = append(topo, kafkadriver.WithPartitions(4), kafkadriver.WithReplicationFactor(1), kafkadriver.WithFetchMaxWait(300*time.Millisecond))
	}
	topo = append(topo, o.topoOptions...)
	if err := bus.DeclareTask(taskName, topo...); err != nil {
		t.Fatalf("declare: %v", err)
	}
	if err := bus.HandleTask(taskName, eventbus.Handle(r.handle)); err != nil {
		t.Fatalf("handle: %v", err)
	}
	startCtx, cancelStart := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancelStart()
	if err := bus.Start(startCtx); err != nil {
		t.Fatalf("start: %v", err)
	}
	return r
}

// hookFn lets a scenario decide what a handler call does after the delivery was
// recorded: sleep ignoring ctx (a hung handler), or return an error.
type hookFn func(ctx context.Context, seq uint64, repeat bool) error

func (r *rig) setHook(f hookFn) {
	if f == nil {
		r.hook.Store(nil)
		return
	}
	r.hook.Store(&f)
}

func (r *rig) handle(ctx context.Context, _ eventbus.Job, p Payload) error {
	repeat := r.ledger.Seen(p.Seq) // recorded first: a hung or failing handler was still delivered to
	if d := time.Duration(r.handlerDelay.Load()); d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if h := r.hook.Load(); h != nil {
		if err := (*h)(ctx, p.Seq, repeat); err != nil {
			return err
		}
	}
	if !repeat { // a redelivery's age is the outage, not the latency
		d := time.Since(time.Unix(0, p.T))
		r.latency.Observe(d)
		if r.quiet.Load() {
			r.latencyQuiet.Observe(d)
		}
	}
	return nil
}

func (r *rig) close() {
	r.stopProducers()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = r.bus.Close(ctx)
	_ = r.rt.Close()
}

// startProducers publishes until stopProducers. A failed Publish is counted and
// the sequence number stays un-acked (so a message that was delivered anyway is
// reported as delivered_not_acked, an ambiguous publish, not as loss).
func (r *rig) startProducers() {
	pad := strings.Repeat("x", r.opts.payloadSize)
	for i := 0; i < r.opts.producers; i++ {
		r.producers.Add(1)
		go func() {
			defer r.producers.Done()
			var tick *time.Ticker
			if r.opts.rate > 0 {
				tick = time.NewTicker(time.Duration(float64(time.Second) / r.opts.rate))
				defer tick.Stop()
			}
			for !r.stopProducer.Load() {
				if tick != nil {
					<-tick.C
				}
				seq, ok := r.ledger.NextSeq()
				if !ok {
					return
				}
				ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
				start := time.Now()
				var jobOpts []eventbus.JobOption
				if r.opts.keyOf != nil {
					if k := r.opts.keyOf(seq); k != "" {
						jobOpts = append(jobOpts, eventbus.WithConcurrencyKey(k))
					}
				}
				err := r.bus.Enqueue(ctx, taskName, Payload{Seq: seq, T: start.UnixNano(), Data: pad}, jobOpts...)
				cancel()
				for took := time.Since(start).Nanoseconds(); ; {
					cur := r.maxPublish.Load()
					if took <= cur || r.maxPublish.CompareAndSwap(cur, took) {
						break
					}
				}
				if err != nil {
					r.publishErrs.Add(1)
					time.Sleep(50 * time.Millisecond)
					continue
				}
				took := time.Since(start)
				r.publishLat.Observe(took)
				if r.quiet.Load() {
					r.publishQuiet.Observe(took)
					r.publishQuietN.Add(1)
				}
				r.publishOK.Add(1)
				r.lastAckNano.Store(time.Now().UnixNano())
				r.ledger.Ack(seq)
			}
		}()
	}
}

func (r *rig) stopProducers() {
	r.stopProducer.Store(true)
	r.producers.Wait()
}

// waitDrained waits until every acked message was delivered at least once, or
// the deadline passes. It returns the time it took and whether it drained.
func (r *rig) waitDrained(limit time.Duration) (time.Duration, bool) {
	start := time.Now()
	for time.Since(start) < limit {
		if r.ledger.Outstanding() == 0 {
			return time.Since(start), true
		}
		time.Sleep(200 * time.Millisecond)
	}
	return time.Since(start), false
}

// stableWindow is how long every consumer must stay running, with Ready nil,
// before the bus counts as recovered. Without it a consumer that is running for
// an instant between two failed sessions (measured: Ready flaps during an outage)
// would be reported as recovered too early.
const stableWindow = 2 * time.Second

// waitPublishResumes waits for the first successful Publish after t0 and returns
// how long after t0 it happened (false on timeout). Consumer state alone is a
// poor recovery signal: the NATS and Kafka clients reconnect inside the library
// and the consumer never leaves running (measured), so Publish is the honest one.
func (r *rig) waitPublishResumes(t0 time.Time, limit time.Duration) (time.Duration, bool) {
	for time.Since(t0) < limit {
		if n := r.lastAckNano.Load(); n > t0.UnixNano() {
			return time.Unix(0, n).Sub(t0), true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return time.Since(t0), false
}

// healthProbe samples Ready and Ping while a fault is active so the report can
// say whether the health signals noticed it.
type healthProbe struct {
	n, readyErr, pingErr, notRunning atomic.Int64
	stop                             chan struct{}
	done                             chan struct{}
}

func (r *rig) startHealthProbe() *healthProbe {
	h := &healthProbe{stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(h.done)
		for {
			select {
			case <-h.stop:
				return
			default:
			}
			h.n.Add(1)
			if eventbus.ReadyOf(r.bus) != nil {
				h.readyErr.Add(1)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
			if r.bus.Ping(ctx) != nil {
				h.pingErr.Add(1)
			}
			cancel()
			if !r.allRunning() {
				h.notRunning.Add(1)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}()
	return h
}

func (h *healthProbe) finish() (n, readyErr, pingErr, notRunning int64) {
	close(h.stop)
	<-h.done
	return h.n.Load(), h.readyErr.Load(), h.pingErr.Load(), h.notRunning.Load()
}

// waitConsumersRunning waits until every consumer has been running, with Ready
// nil, continuously for stableWindow. It returns the time from the call until
// that window STARTED (the recovery time) and false on timeout.
func (r *rig) waitConsumersRunning(limit time.Duration) (time.Duration, bool) {
	start := time.Now()
	var since time.Time
	for time.Since(start) < limit {
		if r.allRunning() {
			if since.IsZero() {
				since = time.Now()
			}
			if time.Since(since) >= stableWindow {
				return since.Sub(start), true
			}
		} else {
			since = time.Time{}
		}
		time.Sleep(50 * time.Millisecond)
	}
	return time.Since(start), false
}

func (r *rig) allRunning() bool {
	st, err := eventbus.StatusOf(r.bus)
	if err != nil || len(st) == 0 {
		return false
	}
	for _, s := range st {
		if s.State != eventbus.ConsumerRunning {
			return false
		}
	}
	return eventbus.ReadyOf(r.bus) == nil
}

// stats reads TopologyStats with a short timeout; ok is false while the broker
// is unreachable.
func (r *rig) stats() (s struct {
	Lag, DLQ  int64
	OldestSec float64
}, ok bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	ts, err := r.bus.TopologyStats(ctx, eventbus.TaskRef(taskName))
	if err != nil {
		return s, false
	}
	s.Lag, s.DLQ, s.OldestSec = ts.Lag, ts.DLQ, ts.OldestAge.Seconds()
	return s, true
}

func (r *rig) abandoned() int {
	st, err := eventbus.StatusOf(r.bus)
	if err != nil || len(st) == 0 {
		return 0
	}
	return st[0].Abandoned
}

// rssMiB reads this process's resident set from /proc (Linux only; the harness
// is Linux-only because it also needs the Docker CLI). It returns 0 elsewhere.
func rssMiB() float64 {
	b, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0
	}
	f := strings.Fields(string(b))
	if len(f) < 2 {
		return 0
	}
	pages, _ := strconv.ParseFloat(f[1], 64)
	return pages * float64(os.Getpagesize()) / (1 << 20)
}

func (r *rig) sample(at time.Duration) Sample {
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	s := Sample{At: at, Goroutines: runtime.NumGoroutine(), HeapMiB: float64(m.HeapInuse) / (1 << 20), RSSMiB: rssMiB(), Abandoned: r.abandoned()}
	if st, ok := r.stats(); ok {
		s.Lag, s.DLQ, s.OldestSec = st.Lag, st.DLQ, st.OldestSec
	}
	if out, err := r.fx.d.cmd(10*time.Second, "stats", "--no-stream", "--format", "{{.MemUsage}}", r.fx.name); err == nil {
		s.BrokerMiB = ParseDockerMem(out)
	}
	sum := r.ledger.Summary()
	s.Acked, s.Delivered = sum.Acked, sum.Delivered
	s.LedgerMiB = r.ledger.BytesTouched() / (1 << 20)
	return s
}

func writeResult(t *testing.T, name string, v any) {
	t.Helper()
	dir := os.Getenv("EVENTBUS_CHAOS_OUT")
	if dir == "" {
		return
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Logf("result dir: %v", err)
		return
	}
	if err := perftest.WriteJSON(dir+"/"+name+".json", v); err != nil {
		t.Logf("write result: %v", err)
	}
}

func mustJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

var errNotRecovered = errors.New("not recovered")
