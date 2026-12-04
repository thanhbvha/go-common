package chaos

import (
	"testing"
	"time"
)

func TestLedgerFindsLostDuplicateAndAmbiguous(t *testing.T) {
	l := NewLedger(10)
	for i := 0; i < 6; i++ {
		seq, ok := l.NextSeq()
		if !ok || seq != uint64(i+1) {
			t.Fatalf("NextSeq = %d,%v", seq, ok)
		}
	}
	// 1 acked + delivered once; 2 acked + delivered 3 times; 3 acked, never delivered (lost);
	// 4 not acked but delivered (ambiguous publish); 5 acked + delivered; 6 neither.
	for _, s := range []uint64{1, 2, 3, 5} {
		l.Ack(s)
	}
	l.Seen(1)
	if l.Seen(2) {
		t.Fatal("first delivery reported as a repeat")
	}
	for i := 2; i <= 3; i++ { // the 2nd and 3rd delivery are both repeats
		if !l.Seen(2) {
			t.Fatalf("delivery %d of message 2 not reported as a repeat", i)
		}
	}
	l.Seen(4)
	l.Seen(5)

	s := l.Summary()
	want := Summary{Published: 6, Acked: 4, Delivered: 4, Lost: 1, LostSample: []uint64{3}, Duplicates: 2, DeliveredUnacked: 1, MaxRepeat: 3}
	if s.Published != want.Published || s.Acked != want.Acked || s.Delivered != want.Delivered || s.Lost != want.Lost ||
		s.Duplicates != want.Duplicates || s.DeliveredUnacked != want.DeliveredUnacked || s.MaxRepeat != want.MaxRepeat ||
		len(s.LostSample) != 1 || s.LostSample[0] != 3 {
		t.Fatalf("summary = %+v, want %+v", s, want)
	}
	if l.Outstanding() != 1 {
		t.Fatalf("Outstanding = %d, want 1", l.Outstanding())
	}
	l.Seen(3)
	if l.Outstanding() != 0 {
		t.Fatal("a late delivery must clear the outstanding count")
	}
}

func TestLedgerCapacityAndBounds(t *testing.T) {
	l := NewLedger(2)
	for i := 0; i < 2; i++ {
		if _, ok := l.NextSeq(); !ok {
			t.Fatal("ran out early")
		}
	}
	if _, ok := l.NextSeq(); ok {
		t.Fatal("NextSeq must refuse past capacity instead of indexing out of range")
	}
	l.Seen(0)    // sequence 0 is never issued
	l.Seen(9999) // out of range from a corrupted or foreign message
	if s := l.Summary(); s.Published != 2 || s.Delivered != 0 {
		t.Fatalf("summary after bad input = %+v", s)
	}
}

func TestLedgerConcurrentUse(t *testing.T) {
	l := NewLedger(20000)
	done := make(chan struct{})
	for w := 0; w < 4; w++ {
		go func() {
			defer func() { done <- struct{}{} }()
			for {
				seq, ok := l.NextSeq()
				if !ok {
					return
				}
				l.Ack(seq)
				l.Seen(seq)
				l.Seen(seq)
			}
		}()
	}
	for w := 0; w < 4; w++ {
		<-done
	}
	s := l.Summary()
	if s.Lost != 0 || s.Acked != 20000 || s.Duplicates != 20000 {
		t.Fatalf("summary = %+v", s)
	}
}

func series(vals ...float64) []Sample {
	out := make([]Sample, len(vals))
	for i, v := range vals {
		out[i] = Sample{At: time.Duration(i) * time.Minute, HeapMiB: v, Goroutines: int(v)}
	}
	return out
}

func TestSlopeAndMedian(t *testing.T) {
	heap := func(s Sample) float64 { return s.HeapMiB }
	// +1 MiB per minute is 60 MiB per hour.
	if got := Slope(series(10, 11, 12, 13, 14), heap); got < 59.9 || got > 60.1 {
		t.Fatalf("slope = %v, want 60/hour", got)
	}
	if got := Slope(series(10, 10, 10, 10), heap); got != 0 {
		t.Fatalf("flat slope = %v", got)
	}
	if got := Slope(series(10, 11), heap); got != 0 {
		t.Fatalf("two points must not produce a trend, got %v", got)
	}
	if got := Median(series(5, 1, 9, 3, 7), heap); got != 5 {
		t.Fatalf("median = %v", got)
	}
}

func TestCheckDriftNeedsBothRelativeAndAbsoluteGrowth(t *testing.T) {
	heap := func(s Sample) float64 { return s.HeapMiB }
	cases := []struct {
		name        string
		early, late []Sample
		exceeded    bool
	}{
		{"flat", series(100, 100, 100), series(100, 100, 100), false},
		{"noise inside allowance", series(100, 101, 100), series(110, 108, 109), false}, // 25% + 20 MiB allowed
		{"small process, big percentage", series(4, 4, 4), series(12, 12, 12), false},   // +200% but < 20 MiB absolute
		{"real growth", series(100, 100, 100), series(200, 210, 205), true},
		{"just above allowance", series(100, 100, 100), series(146, 146, 146), true}, // allowed 145
		{"just inside allowance", series(100, 100, 100), series(144, 144, 144), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := CheckDrift("heap", tc.early, tc.late, heap, 0.25, 20)
			if d.Exceeded != tc.exceeded {
				t.Fatalf("%+v, want exceeded=%v", d, tc.exceeded)
			}
		})
	}
	if d := CheckDrift("x", nil, series(1, 2, 3), heap, 0.25, 20); d.Exceeded || d.EarlyN != 0 {
		t.Fatalf("an empty window cannot be judged: %+v", d)
	}
}

func TestWindowIsHalfOpen(t *testing.T) {
	s := series(1, 2, 3, 4, 5)
	w := Window(s, time.Minute, 3*time.Minute)
	if len(w) != 2 || w[0].HeapMiB != 2 || w[1].HeapMiB != 3 {
		t.Fatalf("window = %+v", w)
	}
}

func TestParseDockerMem(t *testing.T) {
	cases := map[string]float64{
		"12.5MiB / 31.2GiB": 12.5,
		"1.5GiB / 31GiB":    1536,
		"512KiB / 1GiB":     0.5,
		"0B / 0B":           0,
		"2MB / 1GB":         2 * 1000 * 1000 / float64(1<<20),
		"":                  0,
		"garbage":           0,
		"-3MiB / 1GiB":      0,
		"abcMiB / 1GiB":     0,
	}
	for in, want := range cases {
		if got := ParseDockerMem(in); got < want-1e-9 || got > want+1e-9 {
			t.Errorf("ParseDockerMem(%q) = %v, want %v", in, got, want)
		}
	}
}

func TestBytesTouchedIsEightPerSequence(t *testing.T) {
	l := NewLedger(100)
	if l.BytesTouched() != 0 {
		t.Fatal("a fresh ledger has touched nothing")
	}
	for i := 0; i < 10; i++ {
		l.NextSeq()
	}
	if got := l.BytesTouched(); got != 80 {
		t.Fatalf("BytesTouched = %v, want 80", got)
	}
	for i := 0; i < 500; i++ {
		l.NextSeq() // past capacity: the count must not run away
	}
	if got := l.BytesTouched(); got != 800 {
		t.Fatalf("BytesTouched past capacity = %v, want 800 (100 slots)", got)
	}
}
