package eventbus

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// runJob delivers one envelope through processDelivery and returns the Job the
// handler saw (copied by value, as the engine hands it over).
func runJob(t *testing.T, env Envelope, deliveryCount int) Job {
	t.Helper()
	cfg := DefaultConfig()
	cfg.ProcessTimeout = time.Hour
	cfg.RetryPolicy = ConstantBackoff{}
	eng := newEngine(cfg, nil, NewCodec(nil))

	payload, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	d := &attemptDelivery{
		message:       transport.Message{ID: env.ID, Type: env.Type, Payload: payload},
		deliveryCount: deliveryCount,
	}
	var got Job
	called := false
	eng.processDelivery(TaskTopology, env.Type, "", func(_ context.Context, job Job) error {
		got, called = job, true
		return nil
	}, d, env.MaxAttempts)
	if !called {
		t.Fatal("handler was not called")
	}
	return got
}

func baseEnvelope() Envelope {
	return Envelope{
		V: 3, ID: "job-id", Kind: TaskTopology, Type: "task",
		Payload: json.RawMessage(`{}`), Attempt: 1, MaxAttempts: 5,
		CreatedAt: time.Now().Add(-time.Minute).UnixMilli(),
	}
}

func TestJobCreatedAtAndRunAt(t *testing.T) {
	env := baseEnvelope()
	created := time.UnixMilli(env.CreatedAt)
	runAt := time.Now().Add(-time.Second).UnixMilli() // after CreatedAt, already due
	env.RunAt = runAt

	job := runJob(t, env, 1)
	if got := job.CreatedAt(); !got.Equal(created) {
		t.Fatalf("CreatedAt = %v, want %v", got, created)
	}
	if got := job.RunAt(); !got.Equal(time.UnixMilli(runAt)) {
		t.Fatalf("RunAt = %v, want %v", got, time.UnixMilli(runAt))
	}
}

func TestJobRunAtZeroWhenDueImmediately(t *testing.T) {
	job := runJob(t, baseEnvelope(), 1) // RunAt == 0
	if got := job.RunAt(); !got.IsZero() {
		t.Fatalf("RunAt = %v, want the zero time for an immediate job", got)
	}
}

func TestMillisToTimeNonPositiveIsZero(t *testing.T) {
	for _, ms := range []int64{0, -1, -1 << 40} {
		if got := millisToTime(ms); !got.IsZero() {
			t.Errorf("millisToTime(%d) = %v, want zero time", ms, got)
		}
	}
	if got := millisToTime(1500); !got.Equal(time.UnixMilli(1500)) {
		t.Errorf("millisToTime(1500) = %v", got)
	}
}

// A legacy v2 envelope has no created_at; CreatedAt must be the zero time, not
// the Unix epoch.
func TestJobCreatedAtZeroForLegacyEnvelope(t *testing.T) {
	job := Job{env: &Envelope{legacy: true}}
	if got := job.CreatedAt(); !got.IsZero() {
		t.Fatalf("CreatedAt = %v, want zero time", got)
	}
}

func TestJobDeliveryAttemptComesFromTransportNotEnvelope(t *testing.T) {
	// Logical attempt 1, but the broker has delivered it 3 times (crash/rebalance).
	var job Job
	job = runJob(t, baseEnvelope(), 3)
	if got := job.DeliveryAttempt(); got != 3 {
		t.Fatalf("DeliveryAttempt = %d, want 3", got)
	}
	// The engine raises the effective Attempt to the delivery count so poison
	// messages still stop; the two counters agree here but come from different
	// sources, which the next case separates.
	if got := job.Attempt(); got != 3 {
		t.Fatalf("Attempt = %d, want 3 (raised to the delivery count)", got)
	}

	// Logical attempt 4 after retries, first broker delivery of the retry message.
	env := baseEnvelope()
	env.Attempt = 4
	job = runJob(t, env, 1)
	if job.Attempt() != 4 || job.DeliveryAttempt() != 1 {
		t.Fatalf("Attempt=%d DeliveryAttempt=%d, want 4 and 1", job.Attempt(), job.DeliveryAttempt())
	}
}

func TestJobHeadersReturnsACopy(t *testing.T) {
	env := baseEnvelope()
	env.Headers = Headers{"traceparent": "t1", "k": "v"}
	job := runJob(t, env, 1)

	h := job.Headers()
	if h["traceparent"] != "t1" || h["k"] != "v" || len(h) != 2 {
		t.Fatalf("Headers = %v", h)
	}
	h["k"] = "changed"
	delete(h, "traceparent")
	h["new"] = "x"
	if job.Header("k") != "v" || job.Header("traceparent") != "t1" || job.Header("new") != "" {
		t.Fatal("editing the returned map changed the job's headers")
	}
	if again := job.Headers(); len(again) != 2 || again["k"] != "v" {
		t.Fatalf("second Headers() = %v, want the original headers", again)
	}
}

func TestJobHeadersNilWhenNone(t *testing.T) {
	job := runJob(t, baseEnvelope(), 1)
	if h := job.Headers(); h != nil {
		t.Fatalf("Headers = %v, want nil", h)
	}
}
