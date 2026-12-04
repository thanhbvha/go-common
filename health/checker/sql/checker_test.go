package sql

import (
	"context"
	"errors"
	"testing"
)

type pinger struct{ err error }

func (p pinger) PingContext(context.Context) error { return p.err }

func TestNew(t *testing.T) {
	boom := errors.New("boom")
	if err := New(pinger{})(t.Context()); err != nil {
		t.Fatalf("healthy pool: %v", err)
	}
	if err := New(pinger{boom})(t.Context()); !errors.Is(err, boom) {
		t.Fatalf("ping error not propagated: %v", err)
	}
	if err := New(nil)(t.Context()); err == nil {
		t.Fatal("nil pool must be unhealthy, not panic")
	}
}
