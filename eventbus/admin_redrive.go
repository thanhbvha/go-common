package eventbus

import (
	"context"
	"fmt"
	"math"
	"time"

	"golang.org/x/time/rate"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// AdminOpRedrive is passed to Config.AdminHook before a dead-letter redrive
// requeues anything. count is the number of selected records.
const AdminOpRedrive AdminOp = "dlq_redrive"

const (
	// MaxRedriveRecords bounds DLQFilter.MaxRecords so one call cannot
	// requeue an unbounded backlog.
	MaxRedriveRecords = 10000

	redrivePageSize  = 500 // records read per listing call
	redriveBatchSize = 100 // IDs per Requeue call
)

// maxRedriveScan bounds how many records one call inspects when few match.
// It is a variable only so a test can lower it.
var maxRedriveScan = 100_000

// DLQFilter selects dead letters for RedriveDeadLetters. Zero fields do not
// filter. Records are taken oldest first.
type DLQFilter struct {
	// Reason and ErrorCode match DeadLetter.Reason and DeadLetter.LastError
	// (the sanitized error code) exactly.
	Reason    string
	ErrorCode string
	// Before and After compare DeadLetter.FailedAt strictly.
	Before time.Time
	After  time.Time
	// MaxRecords is required: 1..MaxRedriveRecords.
	MaxRecords int
}

// RedriveOptions tunes RedriveDeadLetters.
type RedriveOptions struct {
	// DryRun selects and reports without requeueing, running AdminHook or
	// writing an audit line (it only reads, like ListDeadLetters).
	DryRun bool
	// RatePerSecond limits requeued records per second; 0 is unlimited.
	RatePerSecond float64
}

// RedriveReport describes one RedriveDeadLetters call.
type RedriveReport struct {
	// Selected is the number of records that matched the filter.
	Selected int
	// Requeued is the number of records in batches the transport accepted.
	Requeued int
	// Skipped is the number of inspected records that did not match.
	Skipped int
	// Failed is the size of the batch that returned an error. Records after it
	// were not attempted: Selected - Requeued - Failed.
	Failed int
	// Truncated is true when the call stopped at MaxRecords or at the scan
	// limit and more records may remain.
	Truncated bool
}

func (f DLQFilter) matches(r transport.DeadLetter) bool {
	return (f.Reason == "" || r.Reason == f.Reason) &&
		(f.ErrorCode == "" || r.LastError == f.ErrorCode) &&
		(f.Before.IsZero() || r.FailedAt.Before(f.Before)) &&
		(f.After.IsZero() || r.FailedAt.After(f.After))
}

// RedriveDeadLetters requeues the oldest dead letters that match filter.
//
// It works in two phases: a read-only selection (bounded by MaxRecords and an
// internal scan limit), then Requeue in batches of 100 IDs, paced by
// RatePerSecond. AdminHook runs once, between the phases, with the selected
// count. It stops at the first batch that fails.
//
// Requeue reports success or failure, not which IDs another operator already
// requeued, so Requeued counts records in accepted batches. On Kafka, Requeue
// accepts only the complete oldest prefix of each partition (a log cannot
// delete from the middle), so a filter that skips an older record fails there
// with Failed > 0. It is not part of the Bus interface; use
// RedriveDeadLettersOf.
func (b *bus) RedriveDeadLetters(ctx context.Context, ref TopologyRef, filter DLQFilter, opts RedriveOptions) (RedriveReport, error) {
	if filter.MaxRecords < 1 || filter.MaxRecords > MaxRedriveRecords {
		return RedriveReport{}, fmt.Errorf("%w: redrive MaxRecords must be between 1 and %d", ErrInvalidOption, MaxRedriveRecords)
	}
	if opts.RatePerSecond < 0 || math.IsNaN(opts.RatePerSecond) || math.IsInf(opts.RatePerSecond, 0) {
		return RedriveReport{}, fmt.Errorf("%w: redrive RatePerSecond must be a finite number >= 0", ErrInvalidOption)
	}
	release, err := b.engine.beginOperation()
	if err != nil {
		return RedriveReport{}, err
	}
	defer release()
	topo, err := b.adminTopology(ref)
	if err != nil {
		return RedriveReport{}, err
	}
	admin, ok := b.transport.(transport.DLQAdmin)
	if !ok {
		return RedriveReport{}, fmt.Errorf("eventbus: DLQ redrive: %w", ErrNotSupported)
	}

	selected, report, err := b.selectDeadLetters(ctx, admin, topo, filter)
	if err != nil {
		return report, err
	}
	report.Selected = len(selected)
	if opts.DryRun || len(selected) == 0 {
		return report, nil
	}
	err = b.adminAction(ctx, AdminOpRedrive, ref, int64(len(selected)), func() error {
		return requeueInBatches(ctx, admin, topo, selected, opts.RatePerSecond, &report)
	})
	return report, err
}

// selectDeadLetters reads the DLQ oldest first without modifying it. Offsets
// are stable here because nothing is requeued until selection ends.
func (b *bus) selectDeadLetters(ctx context.Context, admin transport.DLQAdmin, topo Topology, filter DLQFilter) ([]transport.DeadLetter, RedriveReport, error) {
	var report RedriveReport
	cursorAdmin, hasCursor := b.transport.(transport.CursorDLQAdmin)
	var selected []transport.DeadLetter
	cursor, offset, scanned := "", 0, 0
	for {
		if err := ctx.Err(); err != nil {
			return nil, report, err
		}
		var records []transport.DeadLetter
		next := ""
		if hasCursor {
			page, err := guardValue(panicScopeAdmin, "DLQ list page", nil, func() (transport.DLQPage, error) {
				return cursorAdmin.ListPage(ctx, topo, cursor, redrivePageSize)
			})
			if err != nil {
				return nil, report, err
			}
			records, next = page.Records, page.NextCursor
		} else {
			var err error
			records, err = guardValue(panicScopeAdmin, "DLQ list", nil, func() ([]transport.DeadLetter, error) {
				return admin.List(ctx, topo, offset, redrivePageSize)
			})
			if err != nil {
				return nil, report, err
			}
			if len(records) == redrivePageSize {
				next = "more"
			}
		}
		for i, record := range records {
			if filter.matches(record) {
				selected = append(selected, record)
				if len(selected) == filter.MaxRecords {
					report.Truncated = i < len(records)-1 || next != ""
					return selected, report, nil
				}
			} else {
				report.Skipped++
			}
			scanned++
			if scanned >= maxRedriveScan {
				report.Truncated = i < len(records)-1 || next != ""
				return selected, report, nil
			}
		}
		if next == "" {
			return selected, report, nil
		}
		cursor, offset = next, offset+len(records)
	}
}

func requeueInBatches(ctx context.Context, admin transport.DLQAdmin, topo Topology, selected []transport.DeadLetter, perSecond float64, report *RedriveReport) error {
	batch := redriveBatchSize
	var limiter *rate.Limiter
	if perSecond > 0 {
		// A batch must fit the limiter's burst or WaitN can never succeed.
		batch = min(batch, max(1, int(perSecond)))
		limiter = rate.NewLimiter(rate.Limit(perSecond), batch)
	}
	for start := 0; start < len(selected); start += batch {
		chunk := selected[start:min(start+batch, len(selected))]
		if limiter != nil {
			if err := limiter.WaitN(ctx, len(chunk)); err != nil {
				// WaitN also fails early when the wait would outlast the
				// deadline; surface that as the context error callers expect.
				if cerr := ctx.Err(); cerr != nil {
					return cerr
				}
				if _, hasDeadline := ctx.Deadline(); hasDeadline {
					return fmt.Errorf("eventbus: DLQ redrive rate limit would exceed the deadline: %w", context.DeadlineExceeded)
				}
				return err
			}
		}
		ids := make([]string, len(chunk))
		for i, record := range chunk {
			ids[i] = record.ID
		}
		if err := guardError(panicScopeAdmin, "DLQ requeue", nil, func() error { return admin.Requeue(ctx, topo, ids) }); err != nil {
			report.Failed = len(chunk)
			return fmt.Errorf("eventbus: DLQ redrive batch at record %d: %w", start, err)
		}
		report.Requeued += len(chunk)
	}
	return nil
}

// RedriveDeadLettersOf calls RedriveDeadLetters on b if it implements the
// method; otherwise it returns ErrNotSupported.
func RedriveDeadLettersOf(b Bus, ctx context.Context, ref TopologyRef, filter DLQFilter, opts RedriveOptions) (RedriveReport, error) {
	type redriver interface {
		RedriveDeadLetters(ctx context.Context, ref TopologyRef, filter DLQFilter, opts RedriveOptions) (RedriveReport, error)
	}
	r, ok := b.(redriver)
	if !ok {
		return RedriveReport{}, ErrNotSupported
	}
	return r.RedriveDeadLetters(ctx, ref, filter, opts)
}
