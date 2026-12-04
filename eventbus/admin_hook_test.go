package eventbus

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/driver/memory"
)

type auditLogger struct {
	noopLogger
	mu    sync.Mutex
	lines []string
}

func (l *auditLogger) Info(msg string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, msg+" "+fmt.Sprint(args...))
}

func (l *auditLogger) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.lines...)
}

// adminBus returns a started bus with n dead letters on task "admin".
func adminBus(t *testing.T, cfg Config, n int) *bus {
	t.Helper()
	instance, err := Open(cfg, WithTransport(memory.New()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	if err := instance.DeclareTask("admin", WithMaxAttempts(1)); err != nil {
		t.Fatal(err)
	}
	if err := instance.HandleTask("admin", func(context.Context, Job) error { return errors.New("secret-payload-detail") }); err != nil {
		t.Fatal(err)
	}
	if err := instance.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	for i := range n {
		if err := instance.Enqueue(context.Background(), "admin", i); err != nil {
			t.Fatal(err)
		}
	}
	ref := TaskRef("admin")
	deadline := time.Now().Add(5 * time.Second)
	for {
		if got, err := instance.CountDeadLetters(context.Background(), ref); err == nil && got == int64(n) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("dead letters never reached %d", n)
		}
		time.Sleep(5 * time.Millisecond)
	}
	return instance.(*bus)
}

func TestPurgeDeadLettersConfirmed(t *testing.T) {
	ctx, ref := context.Background(), TaskRef("admin")
	b := adminBus(t, DefaultConfig(), 3)

	for _, confirm := range []int64{0, 2, 4} {
		err := b.PurgeDeadLettersConfirmed(ctx, ref, PurgeOptions{ConfirmCount: confirm})
		if !errors.Is(err, ErrPurgeCountMismatch) {
			t.Fatalf("confirm %d: err = %v, want ErrPurgeCountMismatch", confirm, err)
		}
		if got, _ := b.CountDeadLetters(ctx, ref); got != 3 {
			t.Fatalf("confirm %d purged anyway: count = %d", confirm, got)
		}
	}
	if err := PurgeDeadLettersConfirmedOf(b, ctx, ref, PurgeOptions{ConfirmCount: 3}); err != nil {
		t.Fatal(err)
	}
	if got, _ := b.CountDeadLetters(ctx, ref); got != 0 {
		t.Fatalf("count after confirmed purge = %d", got)
	}
}

func TestPurgeDeadLettersConfirmedOfNotSupported(t *testing.T) {
	// A Bus that does not implement the optional method (embedded nil interface).
	var foreign struct{ Bus }
	if err := PurgeDeadLettersConfirmedOf(foreign, context.Background(), TaskRef("x"), PurgeOptions{}); !errors.Is(err, ErrNotSupported) {
		t.Fatalf("err = %v, want ErrNotSupported", err)
	}
}

func TestAdminHookDeniesAndAuditsWithoutLeakingData(t *testing.T) {
	ctx, ref := context.Background(), TaskRef("admin")
	logger := &auditLogger{}
	type call struct {
		op    AdminOp
		count int
	}
	var calls []call
	cfg := DefaultConfig()
	cfg.Logger = logger
	cfg.AdminHook = func(_ context.Context, op AdminOp, got TopologyRef, count int) error {
		if got != ref && op != AdminOpResetDegraded {
			t.Errorf("hook ref = %+v", got)
		}
		calls = append(calls, call{op, count})
		return errors.New("not an admin")
	}
	b := adminBus(t, cfg, 2)
	// Memory IDs are tiny integers that would collide with other log text, so
	// the leak check uses a distinctive ID; the hook runs before the transport.
	const recordID = "dlq-record-9f3a"

	denied := map[string]error{
		"requeue": b.RequeueDeadLetters(ctx, ref, []string{recordID}),
		"purge":   b.PurgeDeadLetters(ctx, ref),
		"confirm": b.PurgeDeadLettersConfirmed(ctx, ref, PurgeOptions{ConfirmCount: 2}),
		"reset":   b.ResetDegraded(ctx),
	}
	for name, err := range denied {
		if !errors.Is(err, ErrAdminDenied) {
			t.Fatalf("%s: err = %v, want ErrAdminDenied", name, err)
		}
	}
	if got, _ := b.CountDeadLetters(ctx, ref); got != 2 {
		t.Fatalf("denied operations changed the DLQ: count = %d", got)
	}
	want := []call{{AdminOpRequeue, 1}, {AdminOpPurge, 2}, {AdminOpPurge, 2}, {AdminOpResetDegraded, 0}}
	if fmt.Sprint(calls) != fmt.Sprint(want) {
		t.Fatalf("hook calls = %v, want %v", calls, want)
	}

	lines := logger.snapshot()
	if len(lines) != len(want) {
		t.Fatalf("audit lines = %d, want %d: %v", len(lines), len(want), lines)
	}
	for _, line := range lines {
		if !strings.Contains(line, "denied") {
			t.Fatalf("audit line lacks result: %q", line)
		}
		if strings.Contains(line, "secret-payload-detail") || strings.Contains(line, "not an admin") || strings.Contains(line, recordID) {
			t.Fatalf("audit line leaks data: %q", line)
		}
	}
}

func TestAdminHookAllowsAndPanicDenies(t *testing.T) {
	ctx, ref := context.Background(), TaskRef("admin")
	logger := &auditLogger{}
	cfg := DefaultConfig()
	cfg.Logger = logger
	panicking := false
	cfg.AdminHook = func(context.Context, AdminOp, TopologyRef, int) error {
		if panicking {
			panic("hook crashed")
		}
		return nil
	}
	b := adminBus(t, cfg, 2)

	panicking = true
	if err := b.PurgeDeadLettersConfirmed(ctx, ref, PurgeOptions{ConfirmCount: 2}); !errors.Is(err, ErrAdminDenied) || !errors.Is(err, ErrRecoveredPanic) {
		t.Fatalf("panicking hook: err = %v, want denied + recovered panic", err)
	}
	if got, _ := b.CountDeadLetters(ctx, ref); got != 2 {
		t.Fatalf("panicking hook allowed the purge: count = %d", got)
	}

	panicking = false
	if err := b.PurgeDeadLettersConfirmed(ctx, ref, PurgeOptions{ConfirmCount: 2}); err != nil {
		t.Fatal(err)
	}
	if got, _ := b.CountDeadLetters(ctx, ref); got != 0 {
		t.Fatalf("allowed purge left count = %d", got)
	}
	lines := logger.snapshot()
	if len(lines) != 2 || !strings.Contains(lines[0], "denied") || !strings.Contains(lines[1], "ok") {
		t.Fatalf("audit lines = %v", lines)
	}
}

func TestResetDegradedRunsWithoutHook(t *testing.T) {
	b := adminBus(t, DefaultConfig(), 0)
	b.engine.degraded.Store(true)
	if err := b.ResetDegraded(context.Background()); err != nil {
		t.Fatal(err)
	}
	if b.engine.degraded.Load() {
		t.Fatal("degraded flag still set")
	}
}

func TestAdminHookCoversIntakeControls(t *testing.T) {
	ctx := context.Background()
	logger := &auditLogger{}
	var mu sync.Mutex
	var seen []string
	deny := true
	cfg := DefaultConfig()
	cfg.Logger = logger
	cfg.AdminHook = func(_ context.Context, op AdminOp, ref TopologyRef, count int) error {
		mu.Lock()
		defer mu.Unlock()
		seen = append(seen, fmt.Sprintf("%s/%s/%s/%d", op, ref.Kind, ref.Name, count))
		if deny {
			return errors.New("nope")
		}
		return nil
	}
	b := adminBus(t, cfg, 0)

	checks := []struct {
		name string
		run  func() error
	}{
		{"pause", func() error { return b.Pause(ctx, "admin") }},
		{"resume", func() error { return b.Resume(ctx, "admin") }},
		{"drain_topology", func() error { return b.DrainTopology(ctx, "admin") }},
		{"restart_consumer", func() error { return b.RestartConsumer(ctx, TaskRef("admin"), "") }},
		{"pause unknown name", func() error { return b.Pause(ctx, "does-not-exist") }},
	}
	for _, c := range checks {
		if err := c.run(); !errors.Is(err, ErrAdminDenied) {
			t.Fatalf("%s: err = %v, want ErrAdminDenied", c.name, err)
		}
	}
	// A denied Pause must not have paused anything; Ready would still be nil
	// and the next allowed Pause/Resume pair must work.
	mu.Lock()
	want := []string{
		"pause/task/admin/0", "resume/task/admin/0", "drain_topology/task/admin/0",
		"restart_consumer/task/admin/0", "pause/task/does-not-exist/0",
	}
	if fmt.Sprint(seen) != fmt.Sprint(want) {
		t.Fatalf("hook saw %v, want %v", seen, want)
	}
	deny = false
	mu.Unlock()

	if err := b.Pause(ctx, "admin"); err != nil {
		t.Fatalf("allowed Pause: %v", err)
	}
	if err := b.Resume(ctx, "admin"); err != nil {
		t.Fatalf("allowed Resume: %v", err)
	}
	if err := b.DrainTopology(ctx, "admin"); err != nil {
		t.Fatalf("allowed DrainTopology: %v", err)
	}
	// Allowed but invalid: the operation's own error surfaces, not a denial.
	if err := b.RestartConsumer(ctx, TaskRef("admin"), ""); err == nil || errors.Is(err, ErrAdminDenied) {
		t.Fatalf("RestartConsumer on a healthy consumer: err = %v, want its own error", err)
	}
	if err := b.Pause(ctx, "does-not-exist"); !errors.Is(err, ErrUnknownJobType) {
		t.Fatalf("allowed Pause on unknown name: err = %v, want ErrUnknownJobType", err)
	}
	for _, line := range logger.snapshot() {
		if strings.Contains(line, "nope") {
			t.Fatalf("audit line leaks hook error: %q", line)
		}
	}
}

func TestIntakeControlsWithoutHookUnchanged(t *testing.T) {
	ctx := context.Background()
	b := adminBus(t, DefaultConfig(), 0)
	for name, run := range map[string]func() error{
		"pause":  func() error { return b.Pause(ctx, "admin") },
		"resume": func() error { return b.Resume(ctx, "admin") },
		"drain":  func() error { return b.DrainTopology(ctx, "admin") },
	} {
		if err := run(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestAdminRefByNameResolvesKind(t *testing.T) {
	instance, err := Open(DefaultConfig(), WithTransport(memory.New()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	if err := instance.DeclareTask("a-task"); err != nil {
		t.Fatal(err)
	}
	if err := instance.DeclareEvent("an-event"); err != nil {
		t.Fatal(err)
	}
	b := instance.(*bus)
	for name, want := range map[string]TopologyRef{
		"a-task": TaskRef("a-task"), "an-event": EventRef("an-event"), "unknown": TaskRef("unknown"),
	} {
		if got := b.refByName(name); got != want {
			t.Fatalf("refByName(%q) = %+v, want %+v", name, got, want)
		}
	}
}
