package eventbus

import (
	"errors"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// coreOptionSamples is one valid value for every core (eventbus.*) option and
// whether a subscriber may override it. Adding a core option without a row here
// fails TestEveryCoreOptionIsCovered, so the three places that used to be
// edited by hand (validation, subscriber allowlist, docs table) cannot drift.
var coreOptionSamples = []struct {
	key        string
	value      any
	subscriber bool
}{
	{"eventbus.concurrency", 1, true},
	{"eventbus.prefetch", 1, true},
	{"eventbus.max_attempts", 1, true},
	{"eventbus.rate_limit", RateLimit{PerSecond: 1, Burst: 1}, true},
	{"eventbus.ordering_key_concurrency", 1, true},
	{"eventbus.concurrency_key_limit", 1, true},
	{"eventbus.max_payload_bytes", 1, true},
	{"eventbus.process_timeout", time.Second, true},
	{subscriberGroupsOption, []string{"a"}, false},
	{delayDisabledOption, true, false},
	{transport.ResourceNameVersionOption, transport.ResourceNameVersionV2, false},
}

// pinnedDriverSubscriberOptions is an independent copy of the driver options a
// subscriber may override, so editing the production map alone is caught.
var pinnedDriverSubscriberOptions = []string{
	"redis.batch_size", "redis.block", "redis.ack_wait",
	"nats.ack_wait", "nats.batch_size", "nats.fetch_timeout",
	"kafka.fetch_max_wait", "kafka.fetch_max_bytes", "kafka.fetch_min_bytes", "kafka.fetch_max_partition_bytes", "kafka.max_buffered_records", "kafka.max_buffered_bytes",
}

// Every option in the production table needs a sample here, and vice versa.
func TestEveryCoreOptionIsCovered(t *testing.T) {
	seen := map[string]bool{}
	for _, c := range coreOptionSamples {
		seen[c.key] = true
		if _, ok := coreOptions[c.key]; !ok {
			t.Errorf("sample %q has no entry in coreOptions", c.key)
		}
	}
	for key := range coreOptions {
		if !seen[key] {
			t.Errorf("coreOptions[%q] has no sample in coreOptionSamples", key)
		}
	}
	if len(driverSubscriberOptions) != len(pinnedDriverSubscriberOptions) {
		t.Errorf("driverSubscriberOptions has %d entries, pinned list has %d", len(driverSubscriberOptions), len(pinnedDriverSubscriberOptions))
	}
}

func TestCoreOptionSamplesValidateAndSubscriberAllowlist(t *testing.T) {
	for _, c := range coreOptionSamples {
		t.Run(c.key, func(t *testing.T) {
			topo := Topology{Namespace: "ns", JobType: "t", Kind: EventTopology, Options: map[string]any{c.key: c.value}}
			if err := validateTopology(topo, nil); err != nil {
				t.Fatalf("valid sample rejected: %v", err)
			}
			if got := subscriberOptionAllowed(c.key); got != c.subscriber {
				t.Fatalf("subscriberOptionAllowed = %v, want %v", got, c.subscriber)
			}
		})
	}
	for _, key := range pinnedDriverSubscriberOptions {
		if !subscriberOptionAllowed(key) {
			t.Errorf("driver option %q must stay allowed for subscribers", key)
		}
	}
	for _, key := range []string{"eventbus.unknown", "redis.maxlen", "kafka.partitions", "nats.replicas", ""} {
		if subscriberOptionAllowed(key) {
			t.Errorf("option %q must not be allowed for subscribers", key)
		}
	}
}

func TestSubscriberGroupsRejectedOnTask(t *testing.T) {
	topo := Topology{Namespace: "ns", JobType: "t", Kind: TaskTopology, Options: map[string]any{subscriberGroupsOption: []string{"a"}}}
	if err := validateTopology(topo, nil); !errors.Is(err, ErrInvalidOption) {
		t.Fatalf("subscriber groups on a task = %v, want ErrInvalidOption", err)
	}
}

func TestEqualTopology(t *testing.T) {
	mk := func(opts map[string]any) Topology {
		return Topology{Namespace: "ns", JobType: "t", Kind: TaskTopology, Options: opts}
	}
	fn := func() {}
	nan := func() float64 { z := 0.0; return z / z }()

	tests := []struct {
		name string
		a, b Topology
		want bool
	}{
		{"both no options", mk(nil), mk(nil), true},
		{"nil vs empty options", mk(nil), mk(map[string]any{}), true},
		{"same scalar", mk(map[string]any{"eventbus.concurrency": 3}), mk(map[string]any{"eventbus.concurrency": 3}), true},
		{"different scalar", mk(map[string]any{"eventbus.concurrency": 3}), mk(map[string]any{"eventbus.concurrency": 4}), false},
		{"different key", mk(map[string]any{"a": 1}), mk(map[string]any{"b": 1}), false},
		{"extra key", mk(map[string]any{"a": 1}), mk(map[string]any{"a": 1, "b": 2}), false},
		{"int vs int64 stays different", mk(map[string]any{"a": 1}), mk(map[string]any{"a": int64(1)}), false},
		{"nil vs empty map value", mk(map[string]any{"m": map[string]string(nil)}), mk(map[string]any{"m": map[string]string{}}), true},
		{"equal map value", mk(map[string]any{"m": map[string]string{"a": "b"}}), mk(map[string]any{"m": map[string]string{"a": "b"}}), true},
		{"different map value", mk(map[string]any{"m": map[string]string{"a": "b"}}), mk(map[string]any{"m": map[string]string{"a": "c"}}), false},
		{"nil vs empty slice value", mk(map[string]any{"s": []string(nil)}), mk(map[string]any{"s": []string{}}), true},
		{"slice order matters", mk(map[string]any{"s": []string{"a", "b"}}), mk(map[string]any{"s": []string{"b", "a"}}), false},
		{"map vs slice", mk(map[string]any{"v": map[string]string{}}), mk(map[string]any{"v": []string{}}), false},
		{"func is never equal", mk(map[string]any{"f": fn}), mk(map[string]any{"f": fn}), false},
		{"NaN is never equal", mk(map[string]any{"r": RateLimit{PerSecond: nan, Burst: 1}}), mk(map[string]any{"r": RateLimit{PerSecond: nan, Burst: 1}}), false},
		{"different name", Topology{JobType: "a"}, Topology{JobType: "b"}, false},
		{"different namespace", Topology{Namespace: "a"}, Topology{Namespace: "b"}, false},
		{"different kind", Topology{Kind: TaskTopology}, Topology{Kind: EventTopology}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := equalTopology(tt.a, tt.b); got != tt.want {
				t.Fatalf("equalTopology = %v, want %v", got, tt.want)
			}
		})
	}
}

// An identical redeclaration must be a no-op for every value shape cloneTopology
// rewrites (nil map -> empty map, empty slice -> nil), and a different one must
// still conflict. Before equalTopology, a nil map or empty slice option made an
// identical redeclaration fail with ErrConflictingDeclaration.
func TestRedeclareIdenticalOptionsIsIdempotent(t *testing.T) {
	shapes := map[string]TaskOption{
		"nil map":     WithOption("x.map", map[string]string(nil)),
		"empty map":   WithOption("x.map", map[string]string{}),
		"filled map":  WithOption("x.map", map[string]string{"a": "b"}),
		"nil slice":   WithOption("x.s", []string(nil)),
		"empty slice": WithOption("x.s", []string{}),
		"scalar":      WithConcurrency(3),
	}
	for name, opt := range shapes {
		t.Run(name, func(t *testing.T) {
			instance, err := Open(DefaultConfig(), WithTransport(&benchmarkTransport{}))
			if err != nil {
				t.Fatal(err)
			}
			if err := instance.DeclareTask("t", opt); err != nil {
				t.Fatalf("first declare: %v", err)
			}
			if err := instance.DeclareTask("t", opt); err != nil {
				t.Fatalf("identical redeclare: %v", err)
			}
			if err := instance.DeclareTask("t", WithOption("x.other", 1)); !errors.Is(err, ErrConflictingDeclaration) {
				t.Fatalf("different redeclare = %v, want ErrConflictingDeclaration", err)
			}
		})
	}
	t.Run("event with groups", func(t *testing.T) {
		instance, err := Open(DefaultConfig(), WithTransport(&benchmarkTransport{}))
		if err != nil {
			t.Fatal(err)
		}
		if err := instance.DeclareEvent("e", WithSubscriberGroups("b", "a", "a")); err != nil {
			t.Fatal(err)
		}
		if err := instance.DeclareEvent("e", WithSubscriberGroups("a", "b")); err != nil {
			t.Fatalf("same groups reordered = %v, want nil", err)
		}
		if err := instance.DeclareEvent("e", WithSubscriberGroups("a", "c")); !errors.Is(err, ErrConflictingDeclaration) {
			t.Fatalf("different groups = %v, want ErrConflictingDeclaration", err)
		}
	})
}
