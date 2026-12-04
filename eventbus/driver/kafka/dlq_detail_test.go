package kafka

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
	"github.com/twmb/franz-go/pkg/kgo"
)

func TestKafkaDLQDetailRoundTripAndLegacyRecord(t *testing.T) {
	delivery := &kafkaDelivery{record: &kgo.Record{Topic: "orders", Partition: 0, Offset: 1, Timestamp: time.Now()}}
	message := transport.Message{ID: "j", Type: "order", Payload: []byte(`{"v":3}`)}

	withDetail, err := delivery.deadLetterRecord(message, transport.Decision{Reason: "r", ErrorCode: "handler_error", Detail: "billing refused\nforged", Attempts: 2})
	if err != nil {
		t.Fatal(err)
	}
	got, err := decodeKafkaDLQRecord(&kgo.Record{Partition: 0, Offset: 1, Value: withDetail})
	if err != nil {
		t.Fatal(err)
	}
	if got.Detail != "billing refused"+"forged" || got.LastError != "handler_error" {
		t.Fatalf("record = %+v", got)
	}

	// No detail: the stored JSON has no `detail` key, so it equals an older record.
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
	if got, err := decodeKafkaDLQRecord(&kgo.Record{Partition: 0, Offset: 2, Value: plain}); err != nil || got.Detail != "" {
		t.Fatalf("legacy decode: %+v, %v", got, err)
	}

	// Sanitized again on read, even if the stored value is hostile.
	hostile := strings.Replace(string(withDetail), "billing refused", "x\\r\\n\\u0000"+strings.Repeat("z", 1500), 1)
	got, err = decodeKafkaDLQRecord(&kgo.Record{Partition: 0, Offset: 3, Value: []byte(hostile)})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Detail) > transport.MaxDLQDetailBytes || strings.ContainsAny(got.Detail, "\r\n\x00") {
		t.Fatalf("read detail not sanitized: len %d", len(got.Detail))
	}
}

func TestKafkaDLQRecordCountsDetailAgainstTheSizeLimit(t *testing.T) {
	delivery := &kafkaDelivery{record: &kgo.Record{Topic: "orders", Timestamp: time.Now()}}
	// A payload just under the limit still fails once the record is encoded.
	message := transport.Message{Payload: make([]byte, transport.MaxEncodedDLQRecordBytes-100)}
	if _, err := delivery.deadLetterRecord(message, transport.Decision{Reason: "r", Detail: strings.Repeat("d", 500)}); err == nil {
		t.Fatal("an oversized record with a detail encoded without error")
	}
}

func TestKafkaDLQStoredDetailIsSanitizedAtWrite(t *testing.T) {
	delivery := &kafkaDelivery{record: &kgo.Record{Topic: "orders", Timestamp: time.Now()}}
	payload, err := delivery.deadLetterRecord(transport.Message{Payload: []byte(`{"v":3}`)},
		transport.Decision{Reason: "r", ErrorCode: "e", Detail: "x\r\ny\x00" + strings.Repeat("v", 2000), Attempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	var stored kafkaDLQRecord
	if err := json.Unmarshal(payload, &stored); err != nil {
		t.Fatal(err)
	}
	if len(stored.Detail) != transport.MaxDLQDetailBytes || strings.ContainsAny(stored.Detail, "\r\n\x00") {
		t.Fatalf("stored detail not sanitized: len %d", len(stored.Detail))
	}
}
