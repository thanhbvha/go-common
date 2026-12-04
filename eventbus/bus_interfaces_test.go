package eventbus

import (
	"reflect"
	"sort"
	"testing"
)

// Narrow interfaces must stay satisfiable by Bus (and by the concrete bus).
var (
	_ Registrar = Bus(nil)
	_ Publisher = Bus(nil)
	_ Lifecycle = Bus(nil)
	_ Admin     = Bus(nil)
	_ Bus       = (*bus)(nil)
)

// TestBusMethodSetUnchanged pins the exact Bus method set so splitting it into
// narrow interfaces can never silently add or drop a method (wrappers and mocks
// outside this repo depend on it).
func TestBusMethodSetUnchanged(t *testing.T) {
	want := []string{
		"CountDeadLetters", "Close", "DeclareEvent", "DeclareTask", "Drain", "DrainTopology",
		"Enqueue", "EnqueueBatch", "EnqueueBatchWithResult", "EnqueueWithResult",
		"HandleTask", "ListDeadLetters", "Ping", "Pause", "Publish", "PublishWithResult",
		"PurgeDeadLetters", "RequeueDeadLetters", "Resume", "Start", "Stop", "Subscribe",
		"SubscriberStats", "TopologyStats",
	}
	sort.Strings(want)

	typ := reflect.TypeOf((*Bus)(nil)).Elem()
	got := make([]string, 0, typ.NumMethod())
	for i := 0; i < typ.NumMethod(); i++ {
		got = append(got, typ.Method(i).Name)
	}
	sort.Strings(got)

	if !reflect.DeepEqual(got, want) {
		t.Fatalf("Bus method set changed:\n got %v\nwant %v", got, want)
	}

	// The four narrow interfaces must partition Bus with no overlap or gap.
	seen := map[string]string{}
	for name, it := range map[string]reflect.Type{
		"Registrar": reflect.TypeOf((*Registrar)(nil)).Elem(),
		"Publisher": reflect.TypeOf((*Publisher)(nil)).Elem(),
		"Lifecycle": reflect.TypeOf((*Lifecycle)(nil)).Elem(),
		"Admin":     reflect.TypeOf((*Admin)(nil)).Elem(),
	} {
		for i := 0; i < it.NumMethod(); i++ {
			m := it.Method(i).Name
			if prev, dup := seen[m]; dup {
				t.Fatalf("%s declared in both %s and %s", m, prev, name)
			}
			seen[m] = name
		}
	}
	if len(seen) != len(want) {
		t.Fatalf("narrow interfaces cover %d methods, Bus has %d", len(seen), len(want))
	}
}
