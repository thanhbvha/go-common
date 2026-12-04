package eventbus

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

type groupRecorder struct {
	lifecycleTransport
	mu     sync.Mutex
	groups []string
}

func (g *groupRecorder) EnsureSubscription(_ context.Context, s transport.Subscription) error {
	g.mu.Lock()
	g.groups = append(g.groups, s.Group)
	g.mu.Unlock()
	return nil
}

func TestWithSubscriberGroupsProvisionedWithoutLocalHandler(t *testing.T) {
	backend := &groupRecorder{}
	b, err := Open(DefaultConfig(), WithTransport(backend))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close(context.Background()) })
	if err := b.DeclareEvent("event", WithSubscriberGroups("notify", "audit", "audit")); err != nil {
		t.Fatal(err)
	}
	// "audit" has a local handler: provisioned once, via the Subscribe path.
	if err := b.Subscribe("event", "audit", func(context.Context, Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	// A local group outside the declared list stays allowed (union).
	if err := b.Subscribe("event", "extra", func(context.Context, Job) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if err := b.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	for _, g := range backend.groups {
		got[g]++
	}
	if want := map[string]int{"notify": 1, "audit": 1, "extra": 1}; !reflect.DeepEqual(got, want) {
		t.Fatalf("provisioned %v, want %v", got, want)
	}
}

func TestWithSubscriberGroupsDeclarationRules(t *testing.T) {
	b, err := Open(DefaultConfig(), WithTransport(&groupRecorder{}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close(context.Background()) })

	if err := b.DeclareEvent("e", WithSubscriberGroups("b", "a")); err != nil {
		t.Fatal(err)
	}
	if err := b.DeclareEvent("e", WithSubscriberGroups("a", "b", "a")); err != nil {
		t.Fatalf("same set in another order must be an equal declaration: %v", err)
	}
	if err := b.DeclareEvent("e", WithSubscriberGroups("a")); !errors.Is(err, ErrConflictingDeclaration) {
		t.Fatalf("different set: %v", err)
	}
	for name, err := range map[string]error{
		"empty list":     b.DeclareEvent("e1", WithSubscriberGroups()),
		"on a task":      b.DeclareTask("t", WithSubscriberGroups("a")),
		"on a subscribe": b.Subscribe("e", "s", func(context.Context, Job) error { return nil }, WithSubscriberGroups("a")),
	} {
		if !errors.Is(err, ErrInvalidOption) {
			t.Errorf("%s: err = %v, want ErrInvalidOption", name, err)
		}
	}
	if err := b.DeclareEvent("e2", WithSubscriberGroups(" ")); !errors.Is(err, ErrInvalidName) {
		t.Errorf("blank group: err = %v, want ErrInvalidName", err)
	}
}
