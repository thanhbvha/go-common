package eventbus

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/driver/memory"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

type unorderedRecordingTransport struct {
	resultRecordingTransport
}

func (*unorderedRecordingTransport) Capabilities() transport.Capabilities {
	return transport.Capabilities{DelayPrecision: time.Millisecond}
}

func TestConcurrencyKeyDoesNotRequireBrokerOrdering(t *testing.T) {
	backend := &unorderedRecordingTransport{}
	bus, err := Open(DefaultConfig(), WithTransport(backend))
	if err != nil {
		t.Fatal(err)
	}
	if err := bus.DeclareTask("task", WithConcurrencyKeyLimit(1)); err != nil {
		t.Fatal(err)
	}
	if _, err := bus.EnqueueWithResult(context.Background(), "task", nil, WithConcurrencyKey("account-7")); err != nil {
		t.Fatal(err)
	}
	if len(backend.messages) != 1 || backend.messages[0].OrderingKey != "" || backend.messages[0].ConcurrencyKey != "account-7" {
		t.Fatalf("message = %#v", backend.messages)
	}
	if _, err := bus.EnqueueWithResult(context.Background(), "task", nil, WithBrokerOrderingKey("account-7")); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("broker ordering error = %v", err)
	}
}

func TestLegacyOrderingKeySetsBothKeys(t *testing.T) {
	codec := NewCodec(nil)
	_, env, err := codec.EncodeTopology(TaskTopology, "task", nil, 1, WithOrderingKey("account-7"))
	if err != nil {
		t.Fatal(err)
	}
	if env.OrderingKey != "account-7" || env.ConcurrencyKey != "account-7" {
		t.Fatalf("envelope = %#v", env)
	}
}

func TestPublicationRejectsOversizedKeysBeforeBrokerIO(t *testing.T) {
	backend := &unorderedRecordingTransport{}
	bus, err := Open(DefaultConfig(), WithTransport(backend))
	if err != nil {
		t.Fatal(err)
	}
	if err := bus.DeclareTask("task"); err != nil {
		t.Fatal(err)
	}
	key := strings.Repeat("x", maxEnvelopeKeyBytes+1)
	for name, option := range map[string]JobOption{
		"ordering":    WithBrokerOrderingKey(key),
		"concurrency": WithConcurrencyKey(key),
		"dedupe":      WithDedupeKey(key),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := bus.EnqueueWithResult(context.Background(), "task", nil, option); !errors.Is(err, ErrInvalidOption) {
				t.Fatalf("error = %v", err)
			}
		})
	}
	if len(backend.messages) != 0 {
		t.Fatalf("published = %d", len(backend.messages))
	}
}

// A worker that picks a delivery whose key is saturated waits for the key while
// holding its worker slot, so a hot key can occupy workers that other keys
// need. This pins today's behavior (see "Hot keys and worker starvation" in
// reference/README.md); a fix that frees the slot must change this test on purpose.
func TestHotKeyHoldsWorkersWhileColdKeyWaits(t *testing.T) {
	b, err := Open(DefaultConfig(), WithTransport(memory.New()))
	if err != nil {
		t.Fatal(err)
	}
	// Two workers, one slot per key: h1 runs, h2 waits for the key and holds the second worker.
	if err := b.DeclareTask("hol", WithConcurrency(2), WithPrefetch(4), WithConcurrencyKeyLimit(1)); err != nil {
		t.Fatal(err)
	}
	hotStarted, releaseHot := make(chan string, 2), make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(releaseHot) }) }
	coldRan := make(chan struct{})
	if err := b.HandleTask("hol", func(_ context.Context, j Job) error {
		if strings.HasPrefix(j.ID(), "hot") {
			hotStarted <- j.ID()
			<-releaseHot
			return nil
		}
		close(coldRan)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := b.Start(ctx); err != nil {
		t.Fatal(err)
	}
	defer b.Close(ctx)
	defer release() // runs before Close: a failing assertion must not leave handlers blocking it
	for _, id := range []string{"hot-1", "hot-2"} {
		if err := b.Enqueue(ctx, "hol", nil, WithMessageID(id), WithConcurrencyKey("hot")); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.Enqueue(ctx, "hol", nil, WithMessageID("cold-1"), WithConcurrencyKey("cold")); err != nil {
		t.Fatal(err)
	}

	select {
	case <-hotStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("first hot message did not start")
	}
	select {
	case id := <-hotStarted:
		t.Fatalf("%s ran concurrently; the key limit of 1 must make it wait", id)
	case <-coldRan:
		t.Fatal("cold-key message ran while both workers were held by the hot key")
	case <-time.After(300 * time.Millisecond):
	}
	release()
	select {
	case <-coldRan:
	case <-time.After(2 * time.Second):
		t.Fatal("cold-key message did not run after the hot key released")
	}
}
