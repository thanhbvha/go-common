package eventbus

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/driver/memory"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// redriveTransport is a DLQAdmin over a fixed list. Requeue removes the
// records it accepts, like a real driver, and can be told to fail.
type redriveTransport struct {
	benchmarkTransport
	mu       sync.Mutex
	records  []transport.DeadLetter
	batches  [][]string
	failCall int // 1-based Requeue call that fails; 0 = never
	listed   int
}

func (t *redriveTransport) List(_ context.Context, _ transport.Topology, offset, limit int) ([]transport.DeadLetter, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.listed++
	if offset >= len(t.records) {
		return nil, nil
	}
	return append([]transport.DeadLetter(nil), t.records[offset:min(len(t.records), offset+limit)]...), nil
}

func (t *redriveTransport) Requeue(_ context.Context, _ transport.Topology, ids []string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.batches = append(t.batches, append([]string(nil), ids...))
	if t.failCall != 0 && len(t.batches) == t.failCall {
		return errors.New("synthetic requeue failure")
	}
	drop := make(map[string]bool, len(ids))
	for _, id := range ids {
		drop[id] = true
	}
	kept := t.records[:0:0]
	for _, r := range t.records {
		if !drop[r.ID] {
			kept = append(kept, r)
		}
	}
	t.records = kept
	return nil
}

func (t *redriveTransport) Purge(context.Context, transport.Topology) error { return nil }
func (t *redriveTransport) Count(context.Context, transport.Topology) (int64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return int64(len(t.records)), nil
}

func (t *redriveTransport) batchSizes() []int {
	t.mu.Lock()
	defer t.mu.Unlock()
	sizes := make([]int, len(t.batches))
	for i, b := range t.batches {
		sizes[i] = len(b)
	}
	return sizes
}

// cursorRedriveTransport adds the cursor listing Redis and NATS provide.
type cursorRedriveTransport struct{ *redriveTransport }

func (t cursorRedriveTransport) ListPage(_ context.Context, _ transport.Topology, cursor string, limit int) (transport.DLQPage, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	start := 0
	if cursor != "" {
		for i, r := range t.records {
			if r.ID == cursor {
				start = i + 1
			}
		}
	}
	end := min(len(t.records), start+limit)
	page := transport.DLQPage{Records: append([]transport.DeadLetter(nil), t.records[start:end]...)}
	if end < len(t.records) {
		page.NextCursor = t.records[end-1].ID
	}
	return page, nil
}

var redriveEpoch = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// makeRecords builds n records: id "r000".., reason alternating "even"/"odd",
// code "boom" for multiples of 3, FailedAt one hour apart, oldest first.
func makeRecords(n int) []transport.DeadLetter {
	out := make([]transport.DeadLetter, n)
	for i := range out {
		reason := "even"
		if i%2 == 1 {
			reason = "odd"
		}
		code := "other"
		if i%3 == 0 {
			code = "boom"
		}
		out[i] = transport.DeadLetter{
			ID: fmt.Sprintf("r%03d", i), Reason: reason, LastError: code,
			FailedAt: redriveEpoch.Add(time.Duration(i) * time.Hour),
		}
	}
	return out
}

func newRedriveBus(t *testing.T, tr transport.Transport, cfg Config) *bus {
	t.Helper()
	instance, err := Open(cfg, WithTransport(tr))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	if err := instance.DeclareTask("redrive"); err != nil {
		t.Fatal(err)
	}
	return instance.(*bus)
}

func ids(records []transport.DeadLetter) string {
	parts := make([]string, len(records))
	for i, r := range records {
		parts[i] = r.ID
	}
	return strings.Join(parts, ",")
}

func TestRedriveRejectsInvalidArguments(t *testing.T) {
	b := newRedriveBus(t, &redriveTransport{records: makeRecords(3)}, DefaultConfig())
	ref := TaskRef("redrive")
	for name, tc := range map[string]struct {
		filter DLQFilter
		opts   RedriveOptions
	}{
		"zero max":      {DLQFilter{}, RedriveOptions{}},
		"negative max":  {DLQFilter{MaxRecords: -1}, RedriveOptions{}},
		"over cap":      {DLQFilter{MaxRecords: MaxRedriveRecords + 1}, RedriveOptions{}},
		"negative rate": {DLQFilter{MaxRecords: 1}, RedriveOptions{RatePerSecond: -1}},
		"nan rate":      {DLQFilter{MaxRecords: 1}, RedriveOptions{RatePerSecond: nan()}},
	} {
		if _, err := b.RedriveDeadLetters(context.Background(), ref, tc.filter, tc.opts); !errors.Is(err, ErrInvalidOption) {
			t.Fatalf("%s: err = %v, want ErrInvalidOption", name, err)
		}
	}
	if _, err := b.RedriveDeadLetters(context.Background(), TaskRef("nope"), DLQFilter{MaxRecords: 1}, RedriveOptions{}); !errors.Is(err, ErrUndeclaredTopology) {
		t.Fatalf("undeclared topology: err = %v", err)
	}
}

func nan() float64 { var z float64; return z / z }

func TestRedriveSelectsOldestFirstWithFilters(t *testing.T) {
	for name, wrap := range map[string]func(*redriveTransport) transport.Transport{
		"positional list": func(r *redriveTransport) transport.Transport { return r },
		"cursor list":     func(r *redriveTransport) transport.Transport { return cursorRedriveTransport{r} },
	} {
		t.Run(name, func(t *testing.T) {
			cases := []struct {
				name          string
				filter        DLQFilter
				wantIDs       string
				wantSkipped   int
				wantTruncated bool
			}{
				{"reason", DLQFilter{Reason: "odd", MaxRecords: 100}, "r001,r003,r005,r007,r009", 5, false},
				{"error code", DLQFilter{ErrorCode: "boom", MaxRecords: 100}, "r000,r003,r006,r009", 6, false},
				{"both", DLQFilter{Reason: "even", ErrorCode: "boom", MaxRecords: 100}, "r000,r006", 8, false},
				{"before is strict", DLQFilter{Before: redriveEpoch.Add(3 * time.Hour), MaxRecords: 100}, "r000,r001,r002", 7, false},
				{"after is strict", DLQFilter{After: redriveEpoch.Add(7 * time.Hour), MaxRecords: 100}, "r008,r009", 8, false},
				{"cap keeps the oldest and truncates", DLQFilter{ErrorCode: "boom", MaxRecords: 2}, "r000,r003", 2, true},
				{"cap exactly the match count is not truncated", DLQFilter{ErrorCode: "boom", MaxRecords: 4}, "r000,r003,r006,r009", 6, false},
				{"cap on last record is not truncated", DLQFilter{MaxRecords: 10}, "r000,r001,r002,r003,r004,r005,r006,r007,r008,r009", 0, false},
				{"no match", DLQFilter{Reason: "none", MaxRecords: 5}, "", 10, false},
			}
			for _, tc := range cases {
				t.Run(tc.name, func(t *testing.T) {
					fake := &redriveTransport{records: makeRecords(10)}
					b := newRedriveBus(t, wrap(fake), DefaultConfig())
					report, err := b.RedriveDeadLetters(context.Background(), TaskRef("redrive"), tc.filter, RedriveOptions{DryRun: true})
					if err != nil {
						t.Fatal(err)
					}
					want := len(strings.FieldsFunc(tc.wantIDs, func(r rune) bool { return r == ',' }))
					if report.Selected != want || report.Skipped != tc.wantSkipped || report.Truncated != tc.wantTruncated || report.Requeued != 0 || report.Failed != 0 {
						t.Fatalf("report = %+v, want selected %d skipped %d truncated %v", report, want, tc.wantSkipped, tc.wantTruncated)
					}
					// Dry run only reads.
					if len(fake.batches) != 0 {
						t.Fatalf("dry run requeued: %v", fake.batches)
					}
					// A real run requeues exactly the dry run's records.
					if _, err := b.RedriveDeadLetters(context.Background(), TaskRef("redrive"), tc.filter, RedriveOptions{}); err != nil {
						t.Fatal(err)
					}
					var got []string
					for _, batch := range fake.batches {
						got = append(got, batch...)
					}
					if strings.Join(got, ",") != tc.wantIDs {
						t.Fatalf("requeued %q, want %q", strings.Join(got, ","), tc.wantIDs)
					}
				})
			}
		})
	}
}

func TestRedriveBatchesAndStopsAtFirstFailure(t *testing.T) {
	fake := &redriveTransport{records: makeRecords(250)}
	b := newRedriveBus(t, fake, DefaultConfig())
	report, err := b.RedriveDeadLetters(context.Background(), TaskRef("redrive"), DLQFilter{MaxRecords: 250}, RedriveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := fmt.Sprint(fake.batchSizes()); got != "[100 100 50]" {
		t.Fatalf("batch sizes = %s, want [100 100 50]", got)
	}
	if report.Selected != 250 || report.Requeued != 250 || report.Failed != 0 {
		t.Fatalf("report = %+v", report)
	}

	fake = &redriveTransport{records: makeRecords(250), failCall: 2}
	b = newRedriveBus(t, fake, DefaultConfig())
	report, err = b.RedriveDeadLetters(context.Background(), TaskRef("redrive"), DLQFilter{MaxRecords: 250}, RedriveOptions{})
	if err == nil || !strings.Contains(err.Error(), "synthetic requeue failure") {
		t.Fatalf("err = %v, want the requeue failure", err)
	}
	if report.Selected != 250 || report.Requeued != 100 || report.Failed != 100 {
		t.Fatalf("report = %+v, want selected 250 requeued 100 failed 100", report)
	}
	if got := fmt.Sprint(fake.batchSizes()); got != "[100 100]" {
		t.Fatalf("batches after a failure = %s, want the third never attempted", got)
	}
}

func TestRedriveRateLimitShrinksBatchesAndHonorsCancellation(t *testing.T) {
	fake := &redriveTransport{records: makeRecords(5)}
	b := newRedriveBus(t, fake, DefaultConfig())
	// 2 per second: batches of 2, so no batch can exceed the limiter burst.
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	defer cancel()
	report, err := b.RedriveDeadLetters(ctx, TaskRef("redrive"), DLQFilter{MaxRecords: 5}, RedriveOptions{RatePerSecond: 2})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want the context deadline while waiting for the limiter", err)
	}
	if got := fmt.Sprint(fake.batchSizes()); got != "[2]" {
		t.Fatalf("batch sizes = %s, want only the first burst [2]", got)
	}
	if report.Requeued != 2 || report.Failed != 0 {
		t.Fatalf("report = %+v, want requeued 2 failed 0", report)
	}

	// A sub-1 rate still makes progress one record at a time.
	fake = &redriveTransport{records: makeRecords(1)}
	b = newRedriveBus(t, fake, DefaultConfig())
	if report, err := b.RedriveDeadLetters(context.Background(), TaskRef("redrive"), DLQFilter{MaxRecords: 1}, RedriveOptions{RatePerSecond: 0.5}); err != nil || report.Requeued != 1 {
		t.Fatalf("rate 0.5: report = %+v, err = %v", report, err)
	}
}

func TestRedriveHookRunsOnceWithSelectedCount(t *testing.T) {
	var calls []string
	cfg := DefaultConfig()
	cfg.AdminHook = func(_ context.Context, op AdminOp, ref TopologyRef, count int) error {
		calls = append(calls, fmt.Sprintf("%s/%s/%d", op, ref.Name, count))
		return errors.New("denied")
	}
	fake := &redriveTransport{records: makeRecords(250)}
	b := newRedriveBus(t, fake, cfg)
	ref := TaskRef("redrive")

	// A dry run only reads, so it does not need (or trigger) authorization.
	if report, err := b.RedriveDeadLetters(context.Background(), ref, DLQFilter{MaxRecords: 250}, RedriveOptions{DryRun: true}); err != nil || report.Selected != 250 {
		t.Fatalf("dry run: report = %+v, err = %v", report, err)
	}
	if len(calls) != 0 {
		t.Fatalf("dry run called the hook: %v", calls)
	}

	report, err := b.RedriveDeadLetters(context.Background(), ref, DLQFilter{MaxRecords: 250}, RedriveOptions{})
	if !errors.Is(err, ErrAdminDenied) {
		t.Fatalf("err = %v, want ErrAdminDenied", err)
	}
	if fmt.Sprint(calls) != "[dlq_redrive/redrive/250]" {
		t.Fatalf("hook calls = %v, want one call with the selected count", calls)
	}
	if len(fake.batches) != 0 || report.Requeued != 0 || report.Selected != 250 {
		t.Fatalf("a denied redrive requeued: batches %v report %+v", fake.batches, report)
	}

	// Nothing selected: nothing to authorize.
	calls = nil
	if report, err := b.RedriveDeadLetters(context.Background(), ref, DLQFilter{Reason: "none", MaxRecords: 5}, RedriveOptions{}); err != nil || report.Selected != 0 {
		t.Fatalf("empty selection: report = %+v, err = %v", report, err)
	}
	if len(calls) != 0 {
		t.Fatalf("empty selection called the hook: %v", calls)
	}
}

func TestRedriveScanLimitTruncates(t *testing.T) {
	old := maxRedriveScan
	maxRedriveScan = 7
	t.Cleanup(func() { maxRedriveScan = old })
	fake := &redriveTransport{records: makeRecords(20)}
	b := newRedriveBus(t, fake, DefaultConfig())
	report, err := b.RedriveDeadLetters(context.Background(), TaskRef("redrive"), DLQFilter{Reason: "never", MaxRecords: 5}, RedriveOptions{DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	if report.Selected != 0 || report.Skipped != 7 || !report.Truncated {
		t.Fatalf("report = %+v, want 7 skipped and truncated", report)
	}
}

func TestRedriveNotSupported(t *testing.T) {
	var foreign struct{ Bus }
	if _, err := RedriveDeadLettersOf(foreign, context.Background(), TaskRef("x"), DLQFilter{MaxRecords: 1}, RedriveOptions{}); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("foreign bus: err = %v, want ErrNotSupported", err)
	}
	// A transport without DLQAdmin.
	instance, err := Open(DefaultConfig(), WithTransport(&benchmarkTransport{}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	if err := instance.DeclareTask("redrive"); err != nil {
		t.Fatal(err)
	}
	if _, err := RedriveDeadLettersOf(instance, context.Background(), TaskRef("redrive"), DLQFilter{MaxRecords: 1}, RedriveOptions{}); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("no DLQAdmin: err = %v, want ErrNotSupported", err)
	}
}

func TestRedrivePanicInTransportIsRecovered(t *testing.T) {
	instance, err := Open(DefaultConfig(), WithTransport(&panickingAdminTransport{}))
	if err != nil {
		t.Fatal(err)
	}
	if err := instance.DeclareTask("admin"); err != nil {
		t.Fatal(err)
	}
	if _, err := RedriveDeadLettersOf(instance, context.Background(), TaskRef("admin"), DLQFilter{MaxRecords: 1}, RedriveOptions{}); !errors.Is(err, ErrRecoveredPanic) {
		t.Fatalf("err = %v, want ErrRecoveredPanic", err)
	}
}

// End to end on the memory driver: real failures land in the DLQ, redrive
// moves only the matching ones back, and the handler runs them again.
func TestRedriveEndToEndOnMemoryDriver(t *testing.T) {
	var mu sync.Mutex
	runs := map[string]int{}
	allow := false
	instance, err := Open(DefaultConfig(), WithTransport(memory.New()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	if err := instance.DeclareTask("redrive", WithMaxAttempts(1)); err != nil {
		t.Fatal(err)
	}
	if err := instance.HandleTask("redrive", func(_ context.Context, job Job) error {
		var name string
		if err := job.Decode(&name); err != nil {
			return err
		}
		mu.Lock()
		defer mu.Unlock()
		runs[name]++
		if allow {
			return nil
		}
		if strings.HasPrefix(name, "perm") {
			return MarkPermanent(errors.New("synthetic"))
		}
		return errors.New("synthetic")
	}); err != nil {
		t.Fatal(err)
	}
	if err := instance.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	ctx, ref := context.Background(), TaskRef("redrive")
	for _, name := range []string{"perm-1", "retry-1", "perm-2", "retry-2"} {
		if err := instance.Enqueue(ctx, "redrive", name); err != nil {
			t.Fatal(err)
		}
	}
	waitFor(t, func() bool { n, _ := instance.CountDeadLetters(ctx, ref); return n == 4 })

	mu.Lock()
	allow = true
	mu.Unlock()
	report, err := RedriveDeadLettersOf(instance, ctx, ref, DLQFilter{Reason: "permanent_error", MaxRecords: 10}, RedriveOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if report.Selected != 2 || report.Requeued != 2 || report.Skipped != 2 || report.Failed != 0 || report.Truncated {
		t.Fatalf("report = %+v, want selected 2 requeued 2 skipped 2", report)
	}
	waitFor(t, func() bool { mu.Lock(); defer mu.Unlock(); return runs["perm-1"] == 2 && runs["perm-2"] == 2 })
	mu.Lock()
	if runs["retry-1"] != 1 || runs["retry-2"] != 1 {
		t.Fatalf("redrive touched non-matching records: %v", runs)
	}
	mu.Unlock()
	if n, _ := instance.CountDeadLetters(ctx, ref); n != 2 {
		t.Fatalf("DLQ count after redrive = %d, want the 2 non-matching records", n)
	}
	// Redriving again finds nothing: requeued records left the DLQ.
	if report, err := RedriveDeadLettersOf(instance, ctx, ref, DLQFilter{Reason: "permanent_error", MaxRecords: 10}, RedriveOptions{}); err != nil || report.Selected != 0 {
		t.Fatalf("second redrive: report = %+v, err = %v", report, err)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("condition not met in time")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// onlyListPage fails the test if the positional List is used when a cursor
// listing exists, and counts how the DLQ was read.
type onlyListPage struct {
	cursorRedriveTransport
	t         *testing.T
	pageCalls int
}

func (o *onlyListPage) List(context.Context, transport.Topology, int, int) ([]transport.DeadLetter, error) {
	o.t.Error("positional List used although ListPage is available")
	return nil, errors.New("positional List must not be used")
}

func (o *onlyListPage) ListPage(ctx context.Context, topo transport.Topology, cursor string, limit int) (transport.DLQPage, error) {
	o.pageCalls++
	return o.cursorRedriveTransport.ListPage(ctx, topo, cursor, limit)
}

// More than one listing page (redrivePageSize = 500): selection must keep
// reading past the first page, in order, on both listing styles.
func TestRedriveSelectionSpansPages(t *testing.T) {
	const total = 1234
	records := makeRecords(total)
	// Only the last three records match, so they sit on the third page.
	for i := range records {
		records[i].Reason = "common"
	}
	for _, i := range []int{total - 3, total - 2, total - 1} {
		records[i].Reason = "tail"
	}
	want := fmt.Sprintf("r%03d,r%03d,r%03d", total-3, total-2, total-1)

	t.Run("cursor", func(t *testing.T) {
		fake := &onlyListPage{cursorRedriveTransport: cursorRedriveTransport{&redriveTransport{records: append([]transport.DeadLetter(nil), records...)}}, t: t}
		b := newRedriveBus(t, fake, DefaultConfig())
		report, err := b.RedriveDeadLetters(context.Background(), TaskRef("redrive"), DLQFilter{Reason: "tail", MaxRecords: 10}, RedriveOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if report.Selected != 3 || report.Skipped != total-3 || report.Requeued != 3 || report.Truncated {
			t.Fatalf("report = %+v", report)
		}
		if fake.pageCalls != 3 {
			t.Fatalf("ListPage calls = %d, want 3 pages of up to %d", fake.pageCalls, redrivePageSize)
		}
		if got := fmt.Sprint(fake.batches); got != "[["+strings.ReplaceAll(want, ",", " ")+"]]" {
			t.Fatalf("requeued batches %s, want one batch [%s]", got, strings.ReplaceAll(want, ",", " "))
		}
	})

	t.Run("positional", func(t *testing.T) {
		fake := &redriveTransport{records: append([]transport.DeadLetter(nil), records...)}
		b := newRedriveBus(t, fake, DefaultConfig())
		report, err := b.RedriveDeadLetters(context.Background(), TaskRef("redrive"), DLQFilter{Reason: "tail", MaxRecords: 10}, RedriveOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if report.Selected != 3 || report.Skipped != total-3 || report.Requeued != 3 {
			t.Fatalf("report = %+v", report)
		}
		if fake.listed != 3 {
			t.Fatalf("List calls = %d, want 3", fake.listed)
		}
		if got := fmt.Sprint(fake.batches); got != "[["+strings.ReplaceAll(want, ",", " ")+"]]" {
			t.Fatalf("requeued batches %s, want one batch [%s]", got, strings.ReplaceAll(want, ",", " "))
		}
	})
}

// Selection must stop reading as soon as it has MaxRecords, not scan the rest.
func TestRedriveStopsReadingOnceFull(t *testing.T) {
	fake := &onlyListPage{cursorRedriveTransport: cursorRedriveTransport{&redriveTransport{records: makeRecords(2000)}}, t: t}
	b := newRedriveBus(t, fake, DefaultConfig())
	report, err := b.RedriveDeadLetters(context.Background(), TaskRef("redrive"), DLQFilter{MaxRecords: 3}, RedriveOptions{DryRun: true})
	if err != nil {
		t.Fatal(err)
	}
	if report.Selected != 3 || !report.Truncated || fake.pageCalls != 1 {
		t.Fatalf("report = %+v, ListPage calls = %d, want 3 selected, truncated, 1 page", report, fake.pageCalls)
	}
}

// The MaxRecords-th match can be the last record of a listing page while the
// DLQ continues on the next page: that must still report Truncated.
func TestRedriveTruncatedWhenCapHitsLastRecordOfAPage(t *testing.T) {
	records := makeRecords(redrivePageSize + 10)
	for i := range records {
		records[i].Reason = "other"
	}
	records[redrivePageSize-1].Reason = "hit" // last record of page one

	for name, tr := range map[string]transport.Transport{
		"cursor":     cursorRedriveTransport{&redriveTransport{records: append([]transport.DeadLetter(nil), records...)}},
		"positional": &redriveTransport{records: append([]transport.DeadLetter(nil), records...)},
	} {
		t.Run(name, func(t *testing.T) {
			b := newRedriveBus(t, tr, DefaultConfig())
			report, err := b.RedriveDeadLetters(context.Background(), TaskRef("redrive"), DLQFilter{Reason: "hit", MaxRecords: 1}, RedriveOptions{DryRun: true})
			if err != nil {
				t.Fatal(err)
			}
			if report.Selected != 1 || !report.Truncated {
				t.Fatalf("report = %+v, want selected 1 and truncated (more records follow the page)", report)
			}
		})
	}
}
