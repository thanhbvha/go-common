// Package memory provides an in-process session registry and delivery bus for
// tests, local development and several gateways inside one process. State is
// not shared between processes and is lost on restart; do not use it for a
// real cluster.
package memory

import (
	"context"
	"sync"

	"github.com/thanhbvha/go-common/v2/websocket/routing"
)

const subscriberBuffer = 1024

// Bus connects every transport created from it. Like Redis Pub/Sub and NATS Core
// it keeps nothing: a message published with no subscriber is dropped.
type Bus struct {
	mu   sync.Mutex
	subs map[string]map[*subscription]struct{}
}

func NewBus() *Bus { return &Bus{subs: make(map[string]map[*subscription]struct{})} }

// NewTransport returns a targeted delivery transport on this bus.
func NewTransport(bus *Bus, prefix string, options ...routing.RPCOption) *routing.RPCTransport {
	return routing.NewRPCTransport(&wire{bus}, prefix, options...)
}

type subscription struct {
	mu     sync.Mutex
	ch     chan []byte
	closed bool
	done   chan struct{}
}

type wire struct{ bus *Bus }

func (w *wire) Ready() bool { return w.bus != nil }

// InProcess lets ValidateProduction refuse this transport for a cluster.
func (w *wire) InProcess() bool { return true }

func (w *wire) Publish(ctx context.Context, channel string, b []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	w.bus.mu.Lock()
	targets := make([]*subscription, 0, len(w.bus.subs[channel]))
	for s := range w.bus.subs[channel] {
		targets = append(targets, s)
	}
	w.bus.mu.Unlock()
	for _, s := range targets {
		s.mu.Lock()
		if !s.closed {
			select {
			case s.ch <- b:
			default: // slow subscriber: drop, as a broker would
			}
		}
		s.mu.Unlock()
	}
	return nil
}

func (w *wire) Subscribe(ctx context.Context, channel string, handle func([]byte)) (func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	s := &subscription{ch: make(chan []byte, subscriberBuffer), done: make(chan struct{})}
	w.bus.mu.Lock()
	if w.bus.subs[channel] == nil {
		w.bus.subs[channel] = make(map[*subscription]struct{})
	}
	w.bus.subs[channel][s] = struct{}{}
	w.bus.mu.Unlock()
	go func() {
		defer close(s.done)
		for b := range s.ch {
			handle(b)
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			w.bus.mu.Lock()
			delete(w.bus.subs[channel], s)
			if len(w.bus.subs[channel]) == 0 {
				delete(w.bus.subs, channel)
			}
			w.bus.mu.Unlock()
			s.mu.Lock()
			s.closed = true
			close(s.ch)
			s.mu.Unlock()
		})
		<-s.done
	}, nil
}
