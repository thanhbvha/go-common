package redis

import (
	"context"
	"strings"
	"testing"

	goredis "github.com/redis/go-redis/v9"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func deadLetterSettle(t *testing.T, detail string) transport.DeadLetter {
	t.Helper()
	backend, rc := delayedBackend(t)
	ctx := context.Background()
	topo := transport.Topology{Namespace: "test", JobType: "detail", Kind: transport.TaskTopology}
	if err := backend.EnsureTopology(ctx, topo); err != nil {
		t.Fatal(err)
	}
	d := pendingDelivery(t, backend, rc, topo)
	if err := d.Settle(ctx, transport.Decision{
		Kind: transport.DecisionDeadLetter, Reason: "max_attempts_exceeded", ErrorCode: "handler_error",
		Detail: detail, Attempts: 3,
	}); err != nil {
		t.Fatal(err)
	}
	page, err := backend.ListPage(ctx, topo, "", 10)
	if err != nil || len(page.Records) != 1 {
		t.Fatalf("list: %d records, %v", len(page.Records), err)
	}
	return page.Records[0]
}

func TestRedisDLQDetailRoundTripsThroughTheAtomicTransfer(t *testing.T) {
	record := deadLetterSettle(t, "billing service refused the request")
	if record.Detail != "billing service refused the request" || record.LastError != "handler_error" {
		t.Fatalf("record = %+v", record)
	}
}

// Without a detail the stream entry must be exactly what an older writer
// produced: no `detail` field at all.
func TestRedisDLQWithoutDetailWritesNoDetailField(t *testing.T) {
	backend, rc := delayedBackend(t)
	ctx := context.Background()
	topo := transport.Topology{Namespace: "test", JobType: "plain", Kind: transport.TaskTopology}
	if err := backend.EnsureTopology(ctx, topo); err != nil {
		t.Fatal(err)
	}
	d := pendingDelivery(t, backend, rc, topo)
	if err := d.Settle(ctx, transport.Decision{Kind: transport.DecisionDeadLetter, Reason: "r", ErrorCode: "e", Attempts: 1}); err != nil {
		t.Fatal(err)
	}
	entries, err := rc.XRange(ctx, backend.dlqKey(topo), "-", "+").Result()
	if err != nil || len(entries) != 1 {
		t.Fatalf("entries = %d, %v", len(entries), err)
	}
	if _, present := entries[0].Values["detail"]; present {
		t.Fatalf("a record without detail carries a detail field: %v", entries[0].Values)
	}
	if record, err := decodeDeadLetter(entries[0]); err != nil || record.Detail != "" {
		t.Fatalf("decode: %+v, %v", record, err)
	}
}

func TestRedisDLQDetailIsSanitizedOnWriteAndOnRead(t *testing.T) {
	record := deadLetterSettle(t, "ok\nforged line\x00"+strings.Repeat("q", 2000))
	if len(record.Detail) != transport.MaxDLQDetailBytes || strings.ContainsAny(record.Detail, "\n\x00") {
		t.Fatalf("written detail not bounded/sanitized: len %d %q", len(record.Detail), record.Detail[:30])
	}
	// A record written by something else (or tampered with) is cleaned on read.
	entry := goredis.XMessage{ID: "1-0", Values: map[string]any{
		"payload": `{"id":"x","type":"t"}`, "reason": "r", "error": "e", "attempts": "1", "failed_at": "1",
		"source_stream": "s", "source_group": "g", "source_id": "1-0",
		"detail": "bad\r\nline\x1b[0m" + strings.Repeat("w", 2000),
	}}
	got, err := decodeDeadLetter(entry)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Detail) != transport.MaxDLQDetailBytes || strings.ContainsAny(got.Detail, "\r\n\x1b") {
		t.Fatalf("read detail not sanitized: %q", got.Detail[:30])
	}
	// A non-string detail is a malformed record, not a silent empty detail.
	entry.Values["detail"] = 12
	if _, err := decodeDeadLetter(entry); err == nil {
		t.Fatal("a non-string detail decoded without error")
	}
}

// Requeue copies only the payload, so a detail never travels with the message.
func TestRedisDLQRequeueDropsDetail(t *testing.T) {
	backend, rc := delayedBackend(t)
	ctx := context.Background()
	topo := transport.Topology{Namespace: "test", JobType: "requeue", Kind: transport.TaskTopology}
	if err := backend.EnsureTopology(ctx, topo); err != nil {
		t.Fatal(err)
	}
	d := pendingDelivery(t, backend, rc, topo)
	if err := d.Settle(ctx, transport.Decision{Kind: transport.DecisionDeadLetter, Reason: "r", ErrorCode: "e", Detail: "keep me out of the stream", Attempts: 1}); err != nil {
		t.Fatal(err)
	}
	page, err := backend.ListPage(ctx, topo, "", 10)
	if err != nil || len(page.Records) != 1 {
		t.Fatal(err)
	}
	if err := backend.Requeue(ctx, topo, []string{page.Records[0].ID}); err != nil {
		t.Fatal(err)
	}
	entries, err := rc.XRange(ctx, backend.streamKey(topo), "-", "+").Result()
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		for field, value := range e.Values {
			if field == "detail" || strings.Contains(strings.ToLower(field), "detail") || strings.Contains(value.(string), "keep me out") {
				t.Fatalf("detail travelled with the requeued message: %v", e.Values)
			}
		}
	}
}

// The stored entry itself must already be clean: reading cleans again, so a
// round trip alone cannot tell write-side sanitizing from read-side.
func TestRedisDLQStoredDetailIsSanitizedAtWrite(t *testing.T) {
	backend, rc := delayedBackend(t)
	ctx := context.Background()
	topo := transport.Topology{Namespace: "test", JobType: "rawdetail", Kind: transport.TaskTopology}
	if err := backend.EnsureTopology(ctx, topo); err != nil {
		t.Fatal(err)
	}
	d := pendingDelivery(t, backend, rc, topo)
	if err := d.Settle(ctx, transport.Decision{Kind: transport.DecisionDeadLetter, Reason: "r", ErrorCode: "e", Detail: "x\r\ny\x00" + strings.Repeat("v", 2000), Attempts: 1}); err != nil {
		t.Fatal(err)
	}
	entries, err := rc.XRange(ctx, backend.dlqKey(topo), "-", "+").Result()
	if err != nil || len(entries) != 1 {
		t.Fatalf("entries = %d, %v", len(entries), err)
	}
	stored, _ := entries[0].Values["detail"].(string)
	if len(stored) != transport.MaxDLQDetailBytes || strings.ContainsAny(stored, "\r\n\x00") {
		t.Fatalf("stored detail not sanitized: len %d", len(stored))
	}
}

func TestRedisDLQDetailCountsAgainstTheRecordSizeLimit(t *testing.T) {
	backend, rc := delayedBackend(t)
	ctx := context.Background()
	topo := transport.Topology{Namespace: "test", JobType: "sizelimit", Kind: transport.TaskTopology}
	if err := backend.EnsureTopology(ctx, topo); err != nil {
		t.Fatal(err)
	}
	d := pendingDelivery(t, backend, rc, topo)
	d.msg = transport.Message{Payload: make([]byte, transport.MaxEncodedDLQRecordBytes-len("r")-len("e")-10)}
	// Exactly fits without a detail (10 spare bytes), not with a 200-byte one.
	err := d.Settle(ctx, transport.Decision{Kind: transport.DecisionDeadLetter, Reason: "r", ErrorCode: "e", Detail: strings.Repeat("d", 200), Attempts: 1})
	if err == nil || !strings.Contains(err.Error(), "exceeds") {
		t.Fatalf("err = %v, want the record-size error once the detail is counted", err)
	}
}
