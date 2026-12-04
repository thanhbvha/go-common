package redis

import (
	"testing"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func TestValidateProductionRedis(t *testing.T) {
	backend := &redisTransport{}
	codes := func(options map[string]any) map[string]bool {
		m := map[string]bool{}
		for _, f := range backend.ValidateProduction(transport.Topology{Options: options}) {
			m[f.Code] = true
		}
		return m
	}
	if got := codes(nil); len(got) != 2 || !got["redis.max_ready_entries"] || !got["redis.max_dlq_entries"] {
		t.Fatalf("bare topology findings = %v", got)
	}
	if got := codes(map[string]any{"redis.max_ready_entries": int64(1000)}); len(got) != 1 || !got["redis.max_dlq_entries"] {
		t.Fatalf("only the DLQ bound should be missing: %v", got)
	}
	if got := codes(map[string]any{"redis.max_ready_entries": int64(1000), "redis.max_dlq_entries": int64(100)}); len(got) != 0 {
		t.Fatalf("compliant topology flagged: %v", got)
	}
}

func TestValidateConsumerProductionBatchSize(t *testing.T) {
	backend := &redisTransport{}
	plan := func(concurrency, prefetch int) transport.TimingPlan {
		return transport.TimingPlan{Concurrency: concurrency, Prefetch: prefetch}
	}
	for name, tc := range map[string]struct {
		options map[string]any
		plan    transport.TimingPlan
		want    bool
	}{
		"defaults of Config (10+20)":            {nil, plan(10, 20), true},
		"exactly at the threshold (2+2)":        {nil, plan(2, 2), true},
		"one below the threshold (1+2)":         {nil, plan(1, 2), false},
		"minimal consumer (1+1)":                {nil, plan(1, 1), false},
		"zero plan (direct transport use)":      {nil, plan(0, 0), false},
		"batch set explicitly":                  {map[string]any{"redis.batch_size": int64(32)}, plan(10, 20), false},
		"batch explicitly 1 is a decision":      {map[string]any{"redis.batch_size": int64(1)}, plan(10, 20), false},
		"unrelated options do not count":        {map[string]any{"redis.block": 1}, plan(10, 20), true},
		"capacity from concurrency alone (4+0)": {nil, plan(4, 0), true},
	} {
		findings := backend.ValidateConsumerProduction(transport.Topology{Options: tc.options}, tc.plan)
		if got := len(findings) == 1; got != tc.want || len(findings) > 1 {
			t.Fatalf("%s: findings = %+v, want flagged=%v", name, findings, tc.want)
		}
		if tc.want {
			f := findings[0]
			if f.Code != "redis.batch_size" || !f.Warning || f.Message == "" {
				t.Fatalf("%s: finding = %+v, want a warning coded redis.batch_size", name, f)
			}
		}
	}
}

// The threshold must match how the reader actually clamps the batch: below
// it the setting cannot change what a consumer fetches by much.
func TestBatchSizeWarnThresholdMatchesConsumerBatchClamp(t *testing.T) {
	sub := func(concurrency, prefetch int, batch int64) transport.Subscription {
		return transport.Subscription{
			Topology:    transport.Topology{Options: map[string]any{"redis.batch_size": batch}},
			Concurrency: concurrency, Prefetch: prefetch,
		}
	}
	if got := consumerBatchSize(sub(1, 2, 32)); got != 3 {
		t.Fatalf("1+2 clamp = %d, want 3 (the batch cannot exceed capacity)", got)
	}
	if got := consumerBatchSize(sub(2, 2, 32)); got != int64(batchSizeWarnThreshold) {
		t.Fatalf("2+2 clamp = %d, want %d", got, batchSizeWarnThreshold)
	}
	if got := consumerBatchSize(sub(10, 20, 32)); got != 30 {
		t.Fatalf("10+20 clamp = %d, want 30", got)
	}
}
