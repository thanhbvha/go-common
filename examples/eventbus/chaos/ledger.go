package chaos

import (
	"math"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Payload is the message body of every chaos and soak run. Seq is dense from 1
// so loss is found by scanning, T is the producer's wall clock for end-to-end
// latency, and Data pads the message to a realistic size.
type Payload struct {
	Seq  uint64 `json:"seq"`
	T    int64  `json:"t"`
	Data string `json:"d,omitempty"`
}

// Ledger records, with fixed memory, which sequence numbers the producer was told
// were accepted (Ack) and how many times the consumer saw each (Seen). Memory is
// two uint32 per message and never grows, so a long soak's memory curve is the
// engine's and not the harness's.
type Ledger struct {
	acked []uint32
	seen  []uint32
	next  atomic.Uint64
}

// NewLedger holds sequence numbers 1..capacity.
func NewLedger(capacity int) *Ledger {
	return &Ledger{acked: make([]uint32, capacity+1), seen: make([]uint32, capacity+1)}
}

// NextSeq returns the next sequence number, or false when the ledger is full.
func (l *Ledger) NextSeq() (uint64, bool) {
	n := l.next.Add(1)
	if n >= uint64(len(l.acked)) {
		return 0, false
	}
	return n, true
}

// Ack records that Publish returned success for seq.
func (l *Ledger) Ack(seq uint64) { atomic.StoreUint32(&l.acked[seq], 1) }

// Seen records one delivery of seq and reports whether it was a repeat.
func (l *Ledger) Seen(seq uint64) (repeat bool) {
	if seq == 0 || seq >= uint64(len(l.seen)) {
		return false
	}
	return atomic.AddUint32(&l.seen[seq], 1) > 1
}

// Summary is the outcome of a run.
type Summary struct {
	Published        uint64   `json:"published_attempts"` // sequence numbers handed out
	Acked            uint64   `json:"acked"`              // Publish returned success
	Delivered        uint64   `json:"delivered_unique"`   // distinct sequence numbers seen at least once
	Lost             uint64   `json:"lost"`               // acked but never seen
	LostSample       []uint64 `json:"lost_sample,omitempty"`
	Duplicates       uint64   `json:"duplicate_deliveries"` // deliveries beyond the first
	DeliveredUnacked uint64   `json:"delivered_not_acked"`  // seen although Publish reported failure (ambiguous publish)
	MaxRepeat        uint32   `json:"max_deliveries_of_one_message"`
}

// Summary scans the ledger. Call it after the consumer has drained.
func (l *Ledger) Summary() Summary {
	max := l.next.Load()
	if max >= uint64(len(l.acked)) {
		max = uint64(len(l.acked)) - 1
	}
	s := Summary{Published: max}
	for i := uint64(1); i <= max; i++ {
		acked := atomic.LoadUint32(&l.acked[i]) == 1
		n := atomic.LoadUint32(&l.seen[i])
		if acked {
			s.Acked++
		}
		if n > 0 {
			s.Delivered++
			s.Duplicates += uint64(n - 1)
			s.MaxRepeat = max32(s.MaxRepeat, n)
			if !acked {
				s.DeliveredUnacked++
			}
		}
		if acked && n == 0 {
			s.Lost++
			if len(s.LostSample) < 10 {
				s.LostSample = append(s.LostSample, i)
			}
		}
	}
	return s
}

// BytesTouched is the memory the ledger has used so far: 8 bytes (two uint32)
// per sequence number handed out. Linux commits the pages lazily, so a long run's
// RSS grows with this number alone. Subtract it before judging the process under
// test for a leak; a 60-minute soak measured RSS slope = 8.7 to 8.9 bytes per
// message against these 8, i.e. the whole RSS growth was the harness.
func (l *Ledger) BytesTouched() float64 {
	n := l.next.Load()
	if n >= uint64(len(l.acked)) {
		n = uint64(len(l.acked)) - 1
	}
	return float64(n) * 8
}

// Outstanding is how many acked sequence numbers have not been seen yet. The
// drain wait polls it.
func (l *Ledger) Outstanding() uint64 { return l.Summary().Lost }

func max32(a, b uint32) uint32 {
	if a > b {
		return a
	}
	return b
}

// Sample is one reading of the process under test.
type Sample struct {
	At         time.Duration `json:"at_ns"` // elapsed since the run began, in nanoseconds (time.Duration)
	Goroutines int           `json:"goroutines"`
	HeapMiB    float64       `json:"heap_inuse_mib"` // after a forced GC
	RSSMiB     float64       `json:"rss_mib"`
	BrokerMiB  float64       `json:"broker_mem_mib"` // docker stats of the broker container; 0 when unreadable
	Lag        int64         `json:"lag"`
	OldestSec  float64       `json:"oldest_age_seconds"`
	DLQ        int64         `json:"dlq"`
	Abandoned  int           `json:"abandoned"`
	Acked      uint64        `json:"acked"`
	Delivered  uint64        `json:"delivered"`
	LedgerMiB  float64       `json:"harness_ledger_mib"` // memory the harness's own ledger has touched
}

// Slope is the least-squares trend of v per hour over the samples' time axis.
func Slope(samples []Sample, v func(Sample) float64) float64 {
	n := float64(len(samples))
	if n < 3 {
		return 0
	}
	var sx, sy, sxx, sxy float64
	for _, s := range samples {
		x, y := s.At.Hours(), v(s)
		sx, sy, sxx, sxy = sx+x, sy+y, sxx+x*x, sxy+x*y
	}
	den := n*sxx - sx*sx
	if den == 0 {
		return 0
	}
	return (n*sxy - sx*sy) / den
}

// Median of v over the samples.
func Median(samples []Sample, v func(Sample) float64) float64 {
	if len(samples) == 0 {
		return math.NaN()
	}
	xs := make([]float64, len(samples))
	for i, s := range samples {
		xs[i] = v(s)
	}
	sort.Float64s(xs)
	return xs[len(xs)/2]
}

// Window returns the samples with from <= At < to.
func Window(samples []Sample, from, to time.Duration) []Sample {
	var out []Sample
	for _, s := range samples {
		if s.At >= from && s.At < to {
			out = append(out, s)
		}
	}
	return out
}

// Drift compares a late quiet window with an early one and reports whether the
// resource grew beyond both a relative and an absolute allowance. It is a
// check for monotonic growth, not for noise: both thresholds must be exceeded.
type Drift struct {
	Name         string  `json:"name"`
	Early        float64 `json:"early_median"`
	Late         float64 `json:"late_median"`
	Allowed      float64 `json:"allowed_late"`
	SlopePerHour float64 `json:"slope_per_hour"`
	Exceeded     bool    `json:"exceeded"`
	EarlyN       int     `json:"early_samples"`
	LateN        int     `json:"late_samples"`
}

// CheckDrift flags growth when late > early*(1+rel)+abs.
func CheckDrift(name string, early, late []Sample, v func(Sample) float64, rel, abs float64) Drift {
	d := Drift{Name: name, EarlyN: len(early), LateN: len(late)}
	if len(early) == 0 || len(late) == 0 {
		return d // nothing to compare: not exceeded, and the caller must check the counts
	}
	d.Early, d.Late = Median(early, v), Median(late, v)
	d.Allowed = d.Early*(1+rel) + abs
	d.SlopePerHour = Slope(append(append([]Sample(nil), early...), late...), v)
	d.Exceeded = d.Late > d.Allowed
	return d
}

// ParseDockerMem reads the used part of a `docker stats` MemUsage cell such as
// "12.34MiB / 31.2GiB" and returns it in MiB. It returns 0 for anything else.
func ParseDockerMem(cell string) float64 {
	used, _, _ := strings.Cut(strings.TrimSpace(cell), "/")
	used = strings.TrimSpace(used)
	units := []struct {
		suffix string
		mib    float64
	}{{"GiB", 1024}, {"MiB", 1}, {"KiB", 1.0 / 1024}, {"GB", 1000 * 1000 * 1000 / (1 << 20)}, {"MB", 1000 * 1000 / float64(1<<20)}, {"kB", 1000 / float64(1<<20)}, {"B", 1.0 / (1 << 20)}}
	for _, u := range units {
		if strings.HasSuffix(used, u.suffix) {
			v, err := strconv.ParseFloat(strings.TrimSpace(strings.TrimSuffix(used, u.suffix)), 64)
			if err != nil || v < 0 {
				return 0
			}
			return v * u.mib
		}
	}
	return 0
}
