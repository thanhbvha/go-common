package memory

import (
	"context"
	"strings"
	"testing"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// Memory has no separate read path, so the stored value is what List returns:
// it must be sanitized at write.
func TestMemoryDLQDetailIsSanitizedWhenStored(t *testing.T) {
	backend := New().(*memoryTransport)
	t.Cleanup(func() { _ = backend.Close(context.Background()) })
	ctx := context.Background()
	topo := transport.Topology{Namespace: "mem", JobType: "detail", Kind: transport.TaskTopology}
	if err := backend.EnsureTopology(ctx, topo); err != nil {
		t.Fatal(err)
	}
	if err := backend.Publish(ctx, topo, transport.Message{ID: "m", Type: "detail", Payload: []byte(`{"v":3}`)}); err != nil {
		t.Fatal(err)
	}
	got := make(chan transport.Delivery, 1)
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		_ = backend.Consume(cctx, transport.Subscription{Topology: topo}, func(d transport.Delivery) { got <- d })
	}()
	delivery := <-got
	if err := delivery.Settle(ctx, transport.Decision{Kind: transport.DecisionDeadLetter, Reason: "r", ErrorCode: "e", Detail: "x\r\ny\x00" + strings.Repeat("v", 2000), Attempts: 1}); err != nil {
		t.Fatal(err)
	}
	records, err := backend.List(ctx, topo, 0, 10)
	if err != nil || len(records) != 1 {
		t.Fatalf("list: %d records, %v", len(records), err)
	}
	if len(records[0].Detail) != transport.MaxDLQDetailBytes || strings.ContainsAny(records[0].Detail, "\r\n\x00") {
		t.Fatalf("stored detail not sanitized: len %d", len(records[0].Detail))
	}
}
