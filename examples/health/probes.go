package main

import (
	"context"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"github.com/thanhbvha/go-common/v2/health"
)

// probesReport is what runProbes observed.
type probesReport struct {
	Probes      int
	Executions  int32
	MaxInFlight int32
	AllOK       bool
	Stuck1      string // error of the probe that hit the timeout
	Stuck2      string // error of the next probe while the callback still runs
	Recovered   bool
}

// runProbes shows two guarantees:
//  1. probes that overlap (kubelet plus a load balancer) share one callback
//     execution, so a healthy slow dependency is never reported down;
//  2. a callback that ignores its context is never started twice: later probes
//     report ErrCheckBusy until it returns, then the check recovers.
func runProbes(ctx context.Context, w io.Writer) (probesReport, error) {
	var report probesReport
	var executions, inFlight, maxInFlight atomic.Int32
	checker := health.New().AddReadinessCheck("dependency", func(ctx context.Context) error {
		executions.Add(1)
		n := inFlight.Add(1)
		defer inFlight.Add(-1)
		for {
			m := maxInFlight.Load()
			if n <= m || maxInFlight.CompareAndSwap(m, n) {
				break
			}
		}
		return sleep(ctx, 200*time.Millisecond)
	})

	const probes = 10
	statuses := make(chan health.Status, probes)
	for range probes {
		go func() { statuses <- checker.CheckReadiness(ctx).Status }()
	}
	report.Probes, report.AllOK = probes, true
	for range probes {
		if <-statuses != health.StatusOK {
			report.AllOK = false
		}
	}
	report.Executions, report.MaxInFlight = executions.Load(), maxInFlight.Load()
	_, _ = fmt.Fprintf(w, "overlapping probes: %d probes, all ok=%t, callback executions=%d, max in flight=%d\n",
		report.Probes, report.AllOK, report.Executions, report.MaxInFlight)

	release := make(chan struct{})
	stuck := health.New().WithTimeout(50*time.Millisecond).WithErrorDetails(true).
		AddReadinessCheck("stuck", func(context.Context) error { <-release; return nil })
	report.Stuck1 = stuck.CheckReadiness(ctx).Checks["stuck"].Error
	if err := sleep(ctx, 100*time.Millisecond); err != nil { // let the execution's own deadline pass
		close(release)
		return report, err
	}
	report.Stuck2 = stuck.CheckReadiness(ctx).Checks["stuck"].Error
	close(release)
	for deadline := time.Now().Add(2 * time.Second); time.Now().Before(deadline); {
		if stuck.CheckReadiness(ctx).Status == health.StatusOK {
			report.Recovered = true
			break
		}
		if err := sleep(ctx, 5*time.Millisecond); err != nil {
			return report, err
		}
	}
	_, _ = fmt.Fprintf(w, "stuck callback: first probe=%q, next probe=%q, recovered after release=%t\n",
		report.Stuck1, report.Stuck2, report.Recovered)
	return report, nil
}
