package httpclient

import (
	"context"
	"errors"

	"github.com/sony/gobreaker/v2"
)

// ErrCircuitOpen is returned (wrapping the gobreaker cause, so errors.Is also
// matches gobreaker.ErrOpenState / ErrTooManyRequests) when the breaker rejects
// a request without sending it.
var ErrCircuitOpen = errors.New("httpclient: circuit breaker rejected request")

func setupCircuitBreaker(cfg CBConfig, m *metrics) *gobreaker.TwoStepCircuitBreaker[any] {
	if !cfg.Enabled {
		return nil
	}
	return gobreaker.NewTwoStepCircuitBreaker[any](gobreaker.Settings{
		Name: cfg.Name, MaxRequests: cfg.MaxRequests, Interval: cfg.Interval, Timeout: cfg.Timeout,
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			return counts.Requests >= cfg.ReadyToTripMinRequests && counts.Requests > 0 && float64(counts.TotalFailures)/float64(counts.Requests) >= cfg.ReadyToTripFailRatio
		},
		IsExcluded: func(err error) bool { return errors.Is(err, context.Canceled) },
		OnStateChange: func(name string, from gobreaker.State, to gobreaker.State) {
			m.transition(name, to)
			if cfg.OnStateChange != nil {
				cfg.OnStateChange(name, from, to)
			}
		},
	})
}
