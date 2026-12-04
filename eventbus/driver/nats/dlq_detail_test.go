package nats

import (
	"strings"
	"testing"

	gonats "github.com/nats-io/nats.go"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func TestNATSDLQDetailDecodeLegacyAndHostile(t *testing.T) {
	legacy := &gonats.RawStreamMsg{Sequence: 1, Data: []byte(`{"v":1,"message":{"Payload":"eA=="},"reason":"r","error":"e","attempts":1,"failed_at":1,"source":"s"}`)}
	if got, err := decodeDLQRecord(legacy); err != nil || got.Detail != "" {
		t.Fatalf("legacy record: %+v, %v", got, err)
	}
	hostile := &gonats.RawStreamMsg{Sequence: 2, Data: []byte(`{"v":1,"message":{"Payload":"eA=="},"reason":"r","error":"e","attempts":1,"failed_at":1,"source":"s","detail":"x\r\n\u0000` + strings.Repeat("z", 1500) + `"}`)}
	got, err := decodeDLQRecord(hostile)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Detail) > transport.MaxDLQDetailBytes || strings.ContainsAny(got.Detail, "\r\n\x00") {
		t.Fatalf("read detail not sanitized: len %d", len(got.Detail))
	}
}
