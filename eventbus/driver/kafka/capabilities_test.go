package kafka

import (
	"testing"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func TestCapabilitiesKeepLegacyMirrors(t *testing.T) {
	capabilities := newTestTransport(nil, nil).Capabilities()
	if capabilities.Delay.Precision != capabilities.DelayPrecision || capabilities.Ordering != capabilities.SupportsBrokerOrdering() {
		t.Fatalf("capabilities = %#v", capabilities)
	}
}

// Kafka has no durable (namespace, topology, key) reservation: an idempotent
// producer only dedupes retries inside one producer session, so two producers
// (restart, second instance, application retry) store the same message twice.
// Advertising dedupe would make WithDedupeKey look safe when it is not.
func TestDedupeIsNotAdvertised(t *testing.T) {
	tr := newTestTransport(nil, nil)
	if got := tr.Capabilities().Dedupe; got != transport.DedupeNone {
		t.Fatalf("Dedupe = %v, want DedupeNone", got)
	}
	var backend any = tr
	if _, ok := backend.(transport.PublicationDeduperWithResult); ok {
		t.Fatal("kafka transport implements PublicationDeduperWithResult without a durable reservation")
	}
}
