package eventbus_test

import (
	"bytes"
	"context"
	"encoding/gob"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus"
	"github.com/thanhbvha/go-common/v2/eventbus/eventbustest"
)

// Binary carries any T through the JSON payload as a base64 string, encoded by a
// non-JSON codec (encoding/gob here; swap in protobuf, msgpack, or an AEAD seal).
// The envelope stays JSON, so every driver, the DLQ and WrapInbox are unchanged.
// This is the documented way to send non-JSON payloads; see the reference,
// "Binary and encrypted payloads".
type Binary[T any] struct{ Value T }

func (b Binary[T]) MarshalJSON() ([]byte, error) {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(b.Value); err != nil {
		return nil, err
	}
	return json.Marshal(buf.Bytes()) // []byte marshals as a base64 JSON string
}

func (b *Binary[T]) UnmarshalJSON(data []byte) error {
	var raw []byte
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	return gob.NewDecoder(bytes.NewReader(raw)).Decode(&b.Value)
}

type invoice struct {
	ID     int64 // above 2^53: must survive exactly
	Amount string
	Lines  []string
}

func TestBinaryPayloadRoundTrip(t *testing.T) {
	const id = int64(9007199254740993) // 2^53 + 1: float64 cannot hold it
	b := eventbustest.New(t)
	got := make(chan invoice, 1)
	if err := b.DeclareTask("invoices"); err != nil {
		t.Fatal(err)
	}
	if err := b.HandleTask("invoices", eventbus.Handle(func(_ context.Context, _ eventbus.Job, p Binary[invoice]) error {
		got <- p.Value
		return nil
	})); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, b)

	want := invoice{ID: id, Amount: "12.50", Lines: []string{"a", "b"}}
	if err := b.Enqueue(context.Background(), "invoices", Binary[invoice]{Value: want}); err != nil {
		t.Fatal(err)
	}
	select {
	case v := <-got:
		if v.ID != want.ID || v.Amount != want.Amount || len(v.Lines) != 2 || v.Lines[1] != "b" {
			t.Fatalf("round trip = %+v, want %+v", v, want)
		}
	case <-time.After(eventbustest.DefaultTimeout):
		t.Fatal("handler never ran")
	}
}

// Raw bytes grow by about 4/3 as base64. The documentation states the factor, so
// pin it: if the encoding ever changes, the documented number must change too.
func TestBinaryPayloadOverheadIsBase64(t *testing.T) {
	raw := bytes.Repeat([]byte{0xAB}, 30000)
	enc, err := json.Marshal(raw)
	if err != nil {
		t.Fatal(err)
	}
	ratio := float64(len(enc)) / float64(len(raw))
	if ratio < 1.33 || ratio > 1.34 {
		t.Fatalf("JSON size / raw size = %.3f, want about 1.333 (documented as x1.33)", ratio)
	}
}

// A payload that fails to decode can never succeed on retry, so the handler
// should mark it permanent. The Handle[T] helper does not: it returns a plain
// error, which the engine retries until MaxAttempts.
func TestUndecodableBinaryPayloadShouldBeMarkedPermanent(t *testing.T) {
	var calls atomic.Int32
	b := eventbustest.New(t, func(c *eventbus.Config) {
		c.RetryPolicy = eventbus.ConstantBackoff{Delay: time.Millisecond}
	})
	if err := b.DeclareTask("sealed", eventbus.WithMaxAttempts(3)); err != nil {
		t.Fatal(err)
	}
	if err := b.HandleTask("sealed", func(_ context.Context, job eventbus.Job) error {
		calls.Add(1)
		var p Binary[invoice]
		if err := job.Decode(&p); err != nil {
			return eventbus.MarkPermanent(fmt.Errorf("decode sealed payload: %w", err))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, b)

	// A valid JSON string whose base64 content is not a gob stream: tampered or
	// produced by a different codec.
	if err := b.Enqueue(context.Background(), "sealed", json.RawMessage(`"AAECAwQ="`)); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(eventbustest.DefaultTimeout)
	for {
		n, err := b.CountDeadLetters(context.Background(), eventbus.TaskRef("sealed"))
		if err == nil && n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("dead letters = %d (err %v), want 1", n, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("handler ran %d times, want 1: a decode failure is permanent, not retried", got)
	}
}

// Contrast: the same failure through Handle[T] is retried to exhaustion. This is
// the behavior the docs warn about.
func TestHandleGenericRetriesUndecodableBinaryPayload(t *testing.T) {
	b := eventbustest.New(t, func(c *eventbus.Config) {
		c.RetryPolicy = eventbus.ConstantBackoff{Delay: time.Millisecond}
	})
	var calls atomic.Int32
	if err := b.DeclareTask("generic", eventbus.WithMaxAttempts(3)); err != nil {
		t.Fatal(err)
	}
	if err := b.HandleTask("generic", func(ctx context.Context, job eventbus.Job) error {
		calls.Add(1)
		return eventbus.Handle(func(context.Context, eventbus.Job, Binary[invoice]) error { return nil })(ctx, job)
	}); err != nil {
		t.Fatal(err)
	}
	eventbustest.Start(t, b)
	if err := b.Enqueue(context.Background(), "generic", json.RawMessage(`"AAECAwQ="`)); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(eventbustest.DefaultTimeout)
	for {
		n, err := b.CountDeadLetters(context.Background(), eventbus.TaskRef("generic"))
		if err == nil && n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("dead letters = %d (err %v), want 1", n, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := calls.Load(); got != 3 {
		t.Fatalf("handler ran %d times, want 3 (a decode error through Handle is retried)", got)
	}
}
