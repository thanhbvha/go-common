// Package listen holds the listener bookkeeping shared by foundation adapters.
package listen

import (
	"context"
	"errors"
	"net"
	"slices"
	"sync"
)

// Listen binds a TCP listener for an adapter. It is a variable only so
// listentest can inject accept failures.
var Listen = func(ctx context.Context, address string) (net.Listener, error) {
	return (&net.ListenConfig{}).Listen(ctx, "tcp", address)
}

// Result maps a Serve return value to a Run result. Once ctx is canceled, a nil
// error, a closed listener, or one of the adapter's benign shutdown errors is
// the expected end of serving and becomes ctx.Err(). Any other error is a real
// failure and is returned unchanged so the supervisor reports it.
func Result(ctx context.Context, err error, benign ...error) error {
	if ctx.Err() == nil {
		return err
	}
	if err == nil || errors.Is(err, net.ErrClosed) || slices.ContainsFunc(benign, func(b error) bool { return errors.Is(err, b) }) {
		return ctx.Err()
	}
	return err
}

// Tracker wraps a listener and remembers every accepted connection until it is
// closed, so an adapter whose server has no forced-close API can drop them when
// the shutdown deadline passes. TCP connections keep their *net.TCPConn methods
// (SetKeepAlive, ReadFrom...), which fasthttp probes by type assertion.
//
// TLS: wrap tls.NewListener around the Tracker, never the reverse. Fiber detects
// TLS by the listener's type name (*tls.listener), so Tracker(tls(tcp)) still
// encrypts but makes c.Secure() false and c.Protocol() "http".
type Tracker struct {
	net.Listener
	mu    sync.Mutex
	conns map[net.Conn]struct{}
}

// Track wraps l. The caller must use the result as the listener it serves.
func Track(l net.Listener) *Tracker {
	return &Tracker{Listener: l, conns: make(map[net.Conn]struct{})}
}

// Accept returns the next connection, registered for CloseConns.
func (t *Tracker) Accept() (net.Conn, error) {
	conn, err := t.Listener.Accept()
	if err != nil {
		return nil, err
	}
	var tracked net.Conn
	if tcp, ok := conn.(*net.TCPConn); ok {
		tracked = &trackedTCP{TCPConn: tcp, tracker: t}
	} else {
		tracked = &trackedConn{Conn: conn, tracker: t}
	}
	t.mu.Lock()
	t.conns[tracked] = struct{}{}
	t.mu.Unlock()
	return tracked, nil
}

// CloseConns closes every connection still open and returns the first error.
func (t *Tracker) CloseConns() error {
	t.mu.Lock()
	open := make([]net.Conn, 0, len(t.conns))
	for conn := range t.conns {
		open = append(open, conn)
	}
	t.mu.Unlock()
	var first error
	for _, conn := range open {
		if err := conn.Close(); err != nil && !errors.Is(err, net.ErrClosed) && first == nil {
			first = err
		}
	}
	return first
}

func (t *Tracker) forget(conn net.Conn) {
	t.mu.Lock()
	delete(t.conns, conn)
	t.mu.Unlock()
}

type trackedTCP struct {
	*net.TCPConn
	tracker *Tracker
}

func (c *trackedTCP) Close() error {
	c.tracker.forget(c)
	return c.TCPConn.Close()
}

type trackedConn struct {
	net.Conn
	tracker *Tracker
}

func (c *trackedConn) Close() error {
	c.tracker.forget(c)
	return c.Conn.Close()
}

// Holder owns the listener bound in Start. Set L in Start; Close is idempotent
// and treats an already-closed listener as success.
type Holder struct {
	L    net.Listener
	once sync.Once
	err  error
}

// Close closes L once and returns the first close error, ignoring net.ErrClosed.
func (h *Holder) Close() error {
	h.once.Do(func() {
		if h.L != nil {
			h.err = h.L.Close()
		}
	})
	if errors.Is(h.err, net.ErrClosed) {
		return nil
	}
	return h.err
}
