package kafka

import (
	"testing"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func findings(out []transport.ProductionFinding) map[string]bool {
	m := map[string]bool{} // code -> is warning
	for _, f := range out {
		m[f.Code] = f.Warning
	}
	return m
}

func TestValidateProductionKafka(t *testing.T) {
	backend := &kafkaTransport{}
	bare := findings(backend.ValidateProduction(transport.Topology{}))
	if len(bare) != 3 || bare["kafka.replication_factor"] || bare["kafka.partitions"] || !bare["kafka.min_insync_replicas"] {
		t.Fatalf("bare topology findings = %v (want RF and partitions as errors, min.insync as warning)", bare)
	}

	good := transport.Topology{Options: map[string]any{
		"kafka.replication_factor": int16(3),
		"kafka.partitions":         int32(6),
		"kafka.topic_configs":      map[string]string{"min.insync.replicas": "2"},
	}}
	if got := backend.ValidateProduction(good); len(got) != 0 {
		t.Fatalf("compliant topology flagged: %v", got)
	}

	for _, tt := range []struct {
		name string
		rf   int16
		want bool
	}{{"rf 1", 1, true}, {"rf 2", 2, true}, {"rf 3", 3, false}, {"rf 5", 5, false}} {
		topo := transport.Topology{Options: map[string]any{
			"kafka.replication_factor": tt.rf, "kafka.partitions": int32(1),
			"kafka.topic_configs": map[string]string{"min.insync.replicas": "2"},
		}}
		if _, flagged := findings(backend.ValidateProduction(topo))["kafka.replication_factor"]; flagged != tt.want {
			t.Errorf("%s: flagged = %v, want %v", tt.name, flagged, tt.want)
		}
	}
}
