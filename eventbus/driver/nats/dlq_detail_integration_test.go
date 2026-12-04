//go:build integration

package nats

import (
	"encoding/json"
	"testing"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func TestNATSDLQRecordStoresSanitizedDetailOnlyWhenPresent(t *testing.T) {
	_, _, _, _, delivery, stop := settlementFixture(t, "dlq_detail")
	defer stop()
	message := transport.Message{Payload: []byte(`{"v":3}`)}

	payload, err := delivery.deadLetterRecord(message, transport.Decision{Reason: "r", ErrorCode: "handler_error", Detail: "refused\nforged", Attempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	var record dlqRecord
	if err := json.Unmarshal(payload, &record); err != nil {
		t.Fatal(err)
	}
	if record.Detail != "refusedforged" {
		t.Fatalf("stored detail = %q", record.Detail)
	}

	plain, err := delivery.deadLetterRecord(message, transport.Decision{Reason: "r", ErrorCode: "e", Attempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(plain, &raw); err != nil {
		t.Fatal(err)
	}
	if _, present := raw["detail"]; present {
		t.Fatalf("a record without detail carries a detail key: %s", plain)
	}
}
