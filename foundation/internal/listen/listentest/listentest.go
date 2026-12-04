// Package listentest injects listener failures into foundation adapters. Tests only.
package listentest

import (
	"context"
	"net"
	"sync"
	"testing"

	"github.com/thanhbvha/go-common/v2/foundation/internal/listen"
)

// FailAccept makes adapters bind a listener whose Accept blocks until release
// is called, then fails with err. Closing the listener unblocks Accept with
// net.ErrClosed. It swaps a package variable, so callers must not run in parallel.
func FailAccept(t testing.TB, err error) (release func()) {
	t.Helper()
	original := listen.Listen
	gate := make(chan struct{})
	var once sync.Once
	listen.Listen = func(ctx context.Context, address string) (net.Listener, error) {
		inner, listenErr := original(ctx, address)
		if listenErr != nil {
			return nil, listenErr
		}
		return &failing{Listener: inner, gate: gate, err: err, closed: make(chan struct{})}, nil
	}
	t.Cleanup(func() { listen.Listen = original })
	return func() { once.Do(func() { close(gate) }) }
}

type failing struct {
	net.Listener
	gate      <-chan struct{}
	err       error
	closed    chan struct{}
	closeOnce sync.Once
}

func (f *failing) Accept() (net.Conn, error) {
	select {
	case <-f.gate:
		return nil, f.err
	case <-f.closed:
		return nil, net.ErrClosed
	}
}

func (f *failing) Close() error {
	f.closeOnce.Do(func() { close(f.closed) })
	return f.Listener.Close()
}
