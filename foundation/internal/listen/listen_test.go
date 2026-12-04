package listen

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"testing"
	"time"
)

func TestResult(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	benign := errors.New("benign")
	real := errors.New("accept failed")

	tests := []struct {
		name string
		ctx  context.Context
		err  error
		want error
	}{
		{"running keeps nil", context.Background(), nil, nil},
		{"running keeps benign", context.Background(), benign, benign},
		{"canceled nil is shutdown", canceled, nil, context.Canceled},
		{"canceled closed listener is shutdown", canceled, fmt.Errorf("accept: %w", net.ErrClosed), context.Canceled},
		{"canceled benign is shutdown", canceled, fmt.Errorf("wrapped: %w", benign), context.Canceled},
		{"canceled real failure is reported", canceled, real, real},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := Result(test.ctx, test.err, benign)
			if got != test.want {
				t.Fatalf("got %v, want %v", got, test.want)
			}
		})
	}
}

func TestHolderCloseIsIdempotent(t *testing.T) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	h := Holder{L: l}
	if err := h.Close(); err != nil {
		t.Fatal(err)
	}
	if err := h.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	if err := (&Holder{}).Close(); err != nil {
		t.Fatalf("empty holder: %v", err)
	}
}

func TestTrackerClosesOnlyOpenConnections(t *testing.T) {
	base, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	tracker := Track(base)
	defer tracker.Close()

	accepted := make(chan net.Conn, 2)
	go func() {
		for {
			conn, err := tracker.Accept()
			if err != nil {
				return
			}
			accepted <- conn
		}
	}()
	var clients []net.Conn
	for range 2 {
		client, err := net.Dial("tcp", base.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		clients = append(clients, client)
	}
	first, second := <-accepted, <-accepted
	if _, ok := first.(interface{ SetKeepAlive(bool) error }); !ok {
		t.Fatal("tracked TCP connection lost its TCPConn methods")
	}
	if err := first.Close(); err != nil { // closed by the server on its own
		t.Fatal(err)
	}
	if got := len(tracker.conns); got != 1 {
		t.Fatalf("closed connection still tracked: %d", got)
	}
	if err := tracker.CloseConns(); err != nil {
		t.Fatal(err)
	}
	_ = second
	for i, client := range clients {
		_ = client.SetReadDeadline(time.Now().Add(time.Second))
		if _, err := client.Read(make([]byte, 1)); err == nil || errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("client %d not disconnected: %v", i, err)
		}
	}
	if err := tracker.CloseConns(); err != nil {
		t.Fatalf("second CloseConns: %v", err)
	}
}
