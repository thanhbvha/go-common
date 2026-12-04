package eventbus

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/thanhbvha/go-common/v2/eventbus/driver/memory"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

type secretError struct{ secret string }

func (e *secretError) Error() string { return "db password is " + e.secret }

func TestDLQErrorDetailConfigValidation(t *testing.T) {
	redactor := func(error) string { return "x" }
	for name, tc := range map[string]struct {
		cfg     Config
		invalid bool
	}{
		"default off":               {DefaultConfig(), false},
		"explicit off":              {Config{DLQErrorDetail: DLQErrorDetailOff}, false},
		"off ignores redactor":      {Config{DLQErrorDetail: DLQErrorDetailOff, Redactor: redactor}, false},
		"redacted with redactor":    {Config{DLQErrorDetail: DLQErrorDetailRedacted, Redactor: redactor}, false},
		"redacted without redactor": {Config{DLQErrorDetail: DLQErrorDetailRedacted}, true},
		"unknown mode":              {Config{DLQErrorDetail: "verbose", Redactor: redactor}, true},
		"mode is case sensitive":    {Config{DLQErrorDetail: "Redacted", Redactor: redactor}, true},
	} {
		err := tc.cfg.Validate()
		if tc.invalid != (err != nil) || (err != nil && !errors.Is(err, ErrInvalidConfig)) {
			t.Fatalf("%s: err = %v, want invalid=%v with ErrInvalidConfig", name, err, tc.invalid)
		}
	}
	if _, err := Open(Config{DLQErrorDetail: DLQErrorDetailRedacted}, WithTransport(memory.New())); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("Open without a Redactor: err = %v, want ErrInvalidConfig", err)
	}
}

// deadLetterFor runs one failing job through a real bus and returns the stored
// record, or fails if none arrives.
func deadLetterFor(t *testing.T, cfg Config, handlerErr error) transport.DeadLetter {
	t.Helper()
	instance, err := Open(cfg, WithTransport(memory.New()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = instance.Close(context.Background()) })
	if err := instance.DeclareTask("detail", WithMaxAttempts(1)); err != nil {
		t.Fatal(err)
	}
	if err := instance.HandleTask("detail", func(context.Context, Job) error { return handlerErr }); err != nil {
		t.Fatal(err)
	}
	if err := instance.Start(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := instance.Enqueue(context.Background(), "detail", "payload"); err != nil {
		t.Fatal(err)
	}
	ref := TaskRef("detail")
	waitFor(t, func() bool { n, _ := instance.CountDeadLetters(context.Background(), ref); return n == 1 })
	page, err := instance.ListDeadLetters(context.Background(), ref, "", 10)
	if err != nil || len(page.Records) != 1 {
		t.Fatalf("list: %d records, %v", len(page.Records), err)
	}
	return page.Records[0]
}

func TestDLQDetailOffByDefaultNeverStoresErrorText(t *testing.T) {
	var calls atomic.Int32
	cfg := DefaultConfig()
	cfg.Redactor = func(error) string { calls.Add(1); return "should not be stored" }
	// DLQErrorDetail left at its default: a configured Redactor must not run.
	record := deadLetterFor(t, cfg, &secretError{secret: "hunter2"})
	if record.Detail != "" || calls.Load() != 0 {
		t.Fatalf("detail = %q, redactor calls = %d, want none while DLQErrorDetail is off", record.Detail, calls.Load())
	}
	if strings.Contains(record.LastError, "hunter2") || strings.Contains(record.Reason, "hunter2") {
		t.Fatalf("raw error text leaked into the fixed fields: %+v", record)
	}
}

func TestDLQDetailStoresRedactorOutputOnly(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DLQErrorDetail = DLQErrorDetailRedacted
	var sawType string
	cfg.Redactor = func(err error) string {
		var se *secretError
		if errors.As(err, &se) {
			sawType = "secretError"
			return "database credentials rejected" // the Redactor drops the secret
		}
		return "unclassified"
	}
	record := deadLetterFor(t, cfg, &secretError{secret: "hunter2"})
	if sawType != "secretError" {
		t.Fatal("the Redactor did not receive the handler error")
	}
	if record.Detail != "database credentials rejected" {
		t.Fatalf("detail = %q", record.Detail)
	}
	for _, field := range []string{record.Reason, record.LastError, record.Detail} {
		if strings.Contains(field, "hunter2") {
			t.Fatalf("secret reached the record: %+v", record)
		}
	}
	// The fixed code is still the classification; detail is extra, not a replacement.
	if record.LastError != "handler_error" || record.Reason != "max_attempts_exceeded" {
		t.Fatalf("fixed fields changed: %+v", record)
	}
}

func TestDLQDetailIsBoundedAndSanitizedByTheEngine(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DLQErrorDetail = DLQErrorDetailRedacted
	cfg.Redactor = func(error) string {
		return "first line\nforged: ERROR admin logged in\x00\xff" + strings.Repeat("z", 5000)
	}
	record := deadLetterFor(t, cfg, errors.New("boom"))
	if len(record.Detail) != transport.MaxDLQDetailBytes {
		t.Fatalf("detail length = %d, want it cut at %d", len(record.Detail), transport.MaxDLQDetailBytes)
	}
	if strings.ContainsAny(record.Detail, "\n\x00") || !strings.HasPrefix(record.Detail, "first lineforged: ERROR admin logged in") {
		t.Fatalf("detail not sanitized: %q", record.Detail[:80])
	}
}

func TestDLQDetailRedactorPanicOrEmptyStoresNoDetailButStillDeadLetters(t *testing.T) {
	for name, redactor := range map[string]func(error) string{
		"panic":      func(error) string { panic("redactor crashed with a secret hunter2") },
		"empty":      func(error) string { return "" },
		"whitespace": func(error) string { return " \n\t " },
	} {
		cfg := DefaultConfig()
		cfg.DLQErrorDetail = DLQErrorDetailRedacted
		cfg.Redactor = redactor
		logger := &auditLogger{}
		cfg.Logger = logger
		record := deadLetterFor(t, cfg, errors.New("boom"))
		if record.Detail != "" {
			t.Fatalf("%s: detail = %q, want none", name, record.Detail)
		}
		if record.Reason != "max_attempts_exceeded" {
			t.Fatalf("%s: the record must still be dead-lettered: %+v", name, record)
		}
	}
}

func TestDLQDetailCoversPermanentErrorsButNotDecisionsWithoutHandlerError(t *testing.T) {
	cfg := DefaultConfig()
	cfg.DLQErrorDetail = DLQErrorDetailRedacted
	var got atomic.Value
	cfg.Redactor = func(err error) string {
		got.Store(err)
		return "permanent failure described"
	}
	record := deadLetterFor(t, cfg, MarkPermanent(errors.New("inner")))
	if record.Reason != "permanent_error" || record.Detail != "permanent failure described" {
		t.Fatalf("permanent: %+v", record)
	}
	var pe *PermanentError
	if err, _ := got.Load().(error); !errors.As(err, &pe) {
		t.Fatalf("Redactor received %v, want the PermanentError", got.Load())
	}
}

func TestAttachDetailOnlyTouchesDeadLetterDecisions(t *testing.T) {
	var calls atomic.Int32
	e := &engine{cfg: Config{
		DLQErrorDetail: DLQErrorDetailRedacted, Logger: noopLogger{},
		Redactor: func(error) string { calls.Add(1); return "d" },
	}}
	cause := errors.New("x")
	for kind, want := range map[transport.DecisionKind]string{
		transport.DecisionDeadLetter: "d",
		transport.DecisionRetry:      "",
		transport.DecisionAck:        "",
	} {
		decision := transport.Decision{Kind: kind}
		e.attachDetail(&decision, cause)
		if decision.Detail != want {
			t.Fatalf("kind %v: detail = %q, want %q", kind, decision.Detail, want)
		}
	}
	decision := transport.Decision{Kind: transport.DecisionDeadLetter}
	e.attachDetail(&decision, nil)
	if decision.Detail != "" || calls.Load() != 1 {
		t.Fatalf("nil error: detail = %q, redactor calls = %d, want it skipped", decision.Detail, calls.Load())
	}
}

// The engine hands drivers an already-clean detail; drivers also clean on
// write and read, so only a direct check proves the engine does its part.
func TestAttachDetailSanitizesAndBoundsWhatDriversReceive(t *testing.T) {
	e := &engine{cfg: Config{
		DLQErrorDetail: DLQErrorDetailRedacted, Logger: noopLogger{},
		Redactor: func(error) string { return "a\nb\x00\xff" + strings.Repeat("y", 3000) },
	}}
	decision := transport.Decision{Kind: transport.DecisionDeadLetter}
	e.attachDetail(&decision, errors.New("x"))
	if len(decision.Detail) != transport.MaxDLQDetailBytes || strings.ContainsAny(decision.Detail, "\n\x00") || !strings.HasPrefix(decision.Detail, "ab") {
		t.Fatalf("decision detail not clean before reaching a driver: len %d %q", len(decision.Detail), decision.Detail[:10])
	}
}

type errorCaptureLogger struct {
	noopLogger
	mu    sync.Mutex
	lines []string
}

func (l *errorCaptureLogger) ErrorAsync(msg string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, msg+" "+fmt.Sprint(args...))
}

func (l *errorCaptureLogger) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.lines...)
}

// The panic value can hold the very secret the Redactor was meant to drop, so
// the log line must carry a fixed code only.
func TestDLQDetailRedactorPanicLogsFixedCodeNeverTheValue(t *testing.T) {
	const secret = "hunter2-panic-value"
	cfg := DefaultConfig()
	cfg.DLQErrorDetail = DLQErrorDetailRedacted
	cfg.Redactor = func(error) string { panic("redactor crashed holding " + secret) }
	logger := &errorCaptureLogger{}
	cfg.Logger = logger
	const handlerSecret = "handler-error-secret-9d2"
	record := deadLetterFor(t, cfg, errors.New("token "+handlerSecret))
	if record.Detail != "" {
		t.Fatalf("detail = %q after a Redactor panic", record.Detail)
	}
	var found bool
	for _, line := range logger.snapshot() {
		if strings.Contains(line, secret) || strings.Contains(line, handlerSecret) {
			t.Fatalf("a secret leaked into a log line: %q", line)
		}
		if strings.Contains(line, "DLQ redactor panicked") && strings.Contains(line, "redactor_panic") {
			found = true
		}
	}
	if !found {
		t.Fatalf("no redactor_panic log line among %v", logger.snapshot())
	}
}

// Detail must stay out of every observability channel: the logs the engine
// writes while dead-lettering carry codes only.
func TestDLQDetailNeverReachesLogs(t *testing.T) {
	const marker = "operator-only-detail-text"
	cfg := DefaultConfig()
	cfg.DLQErrorDetail = DLQErrorDetailRedacted
	cfg.Redactor = func(error) string { return marker }
	errs, infos := &errorCaptureLogger{}, &auditLogger{}
	cfg.Logger = &splitLogger{errs: errs, infos: infos}
	record := deadLetterFor(t, cfg, errors.New("boom"))
	if record.Detail != marker {
		t.Fatalf("detail = %q", record.Detail)
	}
	for _, line := range append(errs.snapshot(), infos.snapshot()...) {
		if strings.Contains(line, marker) {
			t.Fatalf("detail reached a log line: %q", line)
		}
	}
}

type splitLogger struct {
	noopLogger
	errs  *errorCaptureLogger
	infos *auditLogger
}

func (l *splitLogger) ErrorAsync(msg string, args ...any) { l.errs.ErrorAsync(msg, args...) }
func (l *splitLogger) Info(msg string, args ...any)       { l.infos.Info(msg, args...) }
func (l *splitLogger) InfoAsync(msg string, args ...any)  { l.infos.Info(msg, args...) }
