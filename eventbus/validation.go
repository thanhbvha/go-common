package eventbus

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func validateName(field, value string) error {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return fmt.Errorf("%w: %s must not be empty", ErrInvalidName, field)
	}
	if trimmed != value {
		return fmt.Errorf("%w: %s must not have surrounding whitespace", ErrInvalidName, field)
	}
	for _, r := range value {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%w: %s contains a control character", ErrInvalidName, field)
		}
	}
	return nil
}

func applyTopologyOptions(topology *Topology, opts []TopologyOption) error {
	for _, opt := range opts {
		if opt == nil {
			return fmt.Errorf("%w: nil topology option", ErrInvalidOption)
		}
		opt(topology)
	}
	return nil
}

func applySubscriberOptions(base Topology, opts []SubscriberOption) (Topology, error) {
	topology := cloneTopology(base)
	overlay := Topology{Namespace: base.Namespace, JobType: base.JobType, Kind: base.Kind}
	if err := applyTopologyOptions(&overlay, opts); err != nil {
		return Topology{}, err
	}
	if overlay.Namespace != base.Namespace || overlay.JobType != base.JobType || overlay.Kind != base.Kind {
		return Topology{}, fmt.Errorf("%w: subscriber option changed topology identity", ErrInvalidOption)
	}
	for key, value := range overlay.Options {
		if !subscriberOptionAllowed(key) {
			return Topology{}, fmt.Errorf("%w: option %q is not valid for a subscriber", ErrInvalidOption, key)
		}
		if topology.Options == nil {
			topology.Options = make(map[string]any)
		}
		topology.Options[key] = cloneOptionValue(value)
	}
	return topology, nil
}

// subscriberOptionAllowed reports whether a local subscriber may override key.
// Core options consult coreOptions; driver options are runtime fetch/admission
// controls only, never provisioning or layout.
func subscriberOptionAllowed(key string) bool {
	if spec, ok := coreOptions[key]; ok {
		return spec.subscriber
	}
	return driverSubscriberOptions[key]
}

var driverSubscriberOptions = map[string]bool{
	"redis.batch_size": true, "redis.block": true, "redis.ack_wait": true,
	"nats.ack_wait": true, "nats.batch_size": true, "nats.fetch_timeout": true,
	"kafka.fetch_max_wait": true, "kafka.fetch_max_bytes": true, "kafka.fetch_min_bytes": true,
	"kafka.fetch_max_partition_bytes": true, "kafka.max_buffered_records": true, "kafka.max_buffered_bytes": true,
}

func cloneTopology(topology Topology) Topology {
	cloned := topology
	if topology.Options != nil {
		cloned.Options = make(map[string]any, len(topology.Options))
		for key, value := range topology.Options {
			cloned.Options[key] = cloneOptionValue(value)
		}
	}
	return cloned
}

func cloneOptionValue(value any) any {
	switch value := value.(type) {
	case map[string]string:
		cloned := make(map[string]string, len(value))
		for key, item := range value {
			cloned[key] = item
		}
		return cloned
	case []string:
		return append([]string(nil), value...)
	default:
		return value
	}
}

func validateTopology(topology Topology, backend transport.Transport) error {
	if err := validateName("topology name", topology.JobType); err != nil {
		return err
	}
	if topology.Kind != TaskTopology && topology.Kind != EventTopology {
		return fmt.Errorf("%w: unknown topology kind %d", ErrInvalidOption, topology.Kind)
	}

	for key, value := range topology.Options {
		if strings.TrimSpace(key) == "" || key != strings.TrimSpace(key) {
			return fmt.Errorf("%w: option key %q is blank or malformed", ErrInvalidOption, key)
		}
		if spec, ok := coreOptions[key]; ok {
			if err := spec.validate(topology, key, value); err != nil {
				return err
			}
			continue
		}
		if strings.HasPrefix(key, "eventbus.") {
			return fmt.Errorf("%w: unknown core option %q", ErrInvalidOption, key)
		}
		prefix, _, hasPrefix := strings.Cut(key, ".")
		if hasPrefix && isBuiltInDriver(prefix) && backend != nil {
			backendName, err := guardValue(panicScopeProvisioning, "transport name", nil, func() (string, error) { return backend.Name(), nil })
			if err != nil {
				return err
			}
			if prefix != backendName {
				return fmt.Errorf("%w: option %q is incompatible with %s transport", ErrInvalidOption, key, backendName)
			}
		}
	}

	if validator, ok := backend.(transport.TopologyValidator); ok {
		if err := guardError(panicScopeProvisioning, "validate topology", nil, func() error { return validator.ValidateTopology(topology) }); err != nil {
			return errors.Join(ErrInvalidOption, err)
		}
	}
	return nil
}

func isBuiltInDriver(name string) bool {
	switch name {
	case "redis", "nats", "kafka", "memory":
		return true
	default:
		return false
	}
}

// coreOption is the single description of one core (eventbus.*) topology
// option: how to validate its value and whether a local subscriber may override
// it. validateTopology and subscriberOptionAllowed both read this table, so a
// new option is added in one place.
type coreOption struct {
	subscriber bool
	validate   func(topology Topology, key string, value any) error
}

func positiveInt(_ Topology, key string, value any) error {
	if v, ok := value.(int); !ok || v <= 0 {
		return fmt.Errorf("%w: %s must be a positive int", ErrInvalidOption, key)
	}
	return nil
}

var coreOptions = map[string]coreOption{
	"eventbus.concurrency":              {subscriber: true, validate: positiveInt},
	"eventbus.prefetch":                 {subscriber: true, validate: positiveInt},
	"eventbus.max_attempts":             {subscriber: true, validate: positiveInt},
	"eventbus.ordering_key_concurrency": {subscriber: true, validate: positiveInt},
	"eventbus.concurrency_key_limit":    {subscriber: true, validate: positiveInt},
	"eventbus.max_payload_bytes":        {subscriber: true, validate: positiveInt},
	"eventbus.rate_limit": {subscriber: true, validate: func(_ Topology, key string, value any) error {
		v, ok := value.(RateLimit)
		// !(x > 0) also rejects NaN; +Inf would silently disable the limiter
		// (x/time/rate treats it as unlimited), so a rate must be finite.
		if !ok || !(v.PerSecond > 0) || math.IsInf(v.PerSecond, 0) || v.Burst <= 0 {
			return fmt.Errorf("%w: %s requires positive rate and burst", ErrInvalidOption, key)
		}
		return nil
	}},
	"eventbus.process_timeout": {subscriber: true, validate: func(_ Topology, key string, value any) error {
		if v, ok := value.(time.Duration); !ok || v <= 0 {
			return fmt.Errorf("%w: %s must be a positive duration", ErrInvalidOption, key)
		}
		return nil
	}},
	subscriberGroupsOption: {validate: func(topology Topology, key string, value any) error {
		groups, ok := value.([]string)
		if !ok || len(groups) == 0 || topology.Kind != EventTopology {
			return fmt.Errorf("%w: %s requires a non-empty group list on an event", ErrInvalidOption, key)
		}
		for _, group := range groups {
			if err := validateName("subscriber group", group); err != nil {
				return err
			}
		}
		return nil
	}},
	delayDisabledOption: {validate: func(_ Topology, key string, value any) error {
		if v, ok := value.(bool); !ok || !v {
			return fmt.Errorf("%w: %s must be true when set", ErrInvalidOption, key)
		}
		return nil
	}},
	transport.ResourceNameVersionOption: {validate: func(_ Topology, key string, value any) error {
		v, ok := value.(string)
		if !ok || (v != transport.ResourceNameVersionV2 && v != transport.ResourceNameVersionLegacy) {
			return fmt.Errorf("%w: %s must be %q or %q", ErrInvalidOption, key, transport.ResourceNameVersionV2, transport.ResourceNameVersionLegacy)
		}
		return nil
	}},
}

// equalTopology reports whether two declarations are the same. It replaces
// reflect.DeepEqual because cloneTopology turns a nil map into an empty one (and
// an empty slice into nil), so DeepEqual called an identical redeclaration a
// conflict. A nil and an empty map or slice are equal here; any other value type
// falls back to DeepEqual, which keeps func and NaN values unequal (a closure
// cannot be proven the same, so redeclaring with one stays a conflict).
func equalTopology(a, b Topology) bool {
	if a.Namespace != b.Namespace || a.JobType != b.JobType || a.Kind != b.Kind || len(a.Options) != len(b.Options) {
		return false
	}
	for key, av := range a.Options {
		bv, ok := b.Options[key]
		if !ok || !equalOptionValue(av, bv) {
			return false
		}
	}
	return true
}

func equalOptionValue(a, b any) bool {
	switch a := a.(type) {
	case []string:
		b, ok := b.([]string)
		return ok && slices.Equal(a, b)
	case map[string]string:
		b, ok := b.(map[string]string)
		return ok && maps.Equal(a, b)
	default:
		return reflect.DeepEqual(a, b)
	}
}
