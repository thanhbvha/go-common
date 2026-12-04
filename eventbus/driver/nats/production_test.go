package nats

import (
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func TestValidateProductionNATS(t *testing.T) {
	backend := &natsTransport{}
	codes := func(topo transport.Topology) map[string]bool {
		m := map[string]bool{}
		for _, f := range backend.ValidateProduction(topo) {
			if f.Warning {
				t.Errorf("%s must be an error, not a warning", f.Code)
			}
			m[f.Code] = true
		}
		return m
	}
	if got := codes(transport.Topology{}); len(got) != 2 || !got["nats.replicas"] || !got["nats.maxage"] {
		t.Fatalf("bare topology findings = %v", got)
	}
	good := transport.Topology{Options: map[string]any{"nats.replicas": 3, "nats.maxage": time.Hour}}
	if got := codes(good); len(got) != 0 {
		t.Fatalf("compliant topology flagged: %v", got)
	}
	for replicas, want := range map[int]bool{1: true, 2: true, 3: false, 5: false} {
		topo := transport.Topology{Options: map[string]any{"nats.replicas": replicas, "nats.maxage": time.Hour}}
		if got := codes(topo)["nats.replicas"]; got != want {
			t.Errorf("replicas %d: flagged = %v, want %v", replicas, got, want)
		}
	}
}
