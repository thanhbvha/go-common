package redis

import (
	"testing"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

func TestNew(t *testing.T) {
	srv := miniredis.RunT(t)
	client := goredis.NewClient(&goredis.Options{Addr: srv.Addr()})
	t.Cleanup(func() { _ = client.Close() })

	if err := New(client)(t.Context()); err != nil {
		t.Fatalf("healthy redis: %v", err)
	}
	srv.Close()
	if err := New(client)(t.Context()); err == nil {
		t.Fatal("stopped redis must be unhealthy")
	}
	if err := New(nil)(t.Context()); err == nil {
		t.Fatal("nil client must be unhealthy, not panic")
	}
}
