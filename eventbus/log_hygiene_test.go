package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

// Nothing the engine writes to Logger, Metrics or Tracer may contain a
// payload, a header value, an error message or a panic value. The test drives
// the failure paths that log, with canary strings planted in each of those, and
// fails if any canary reaches an observability channel.

const (
	canaryPayload = "CANARY-PAYLOAD-7f3a"
	canaryHeader  = "CANARY-HEADER-91bc"
	canaryError   = "CANARY-ERROR-55de"
	canaryPanic   = "CANARY-PANIC-02aa"
)

var allCanaries = []string{canaryPayload, canaryHeader, canaryError, canaryPanic}

// recordingObs captures everything the engine hands to Logger, Metrics and
// Tracer as one string per call, including every argument rendered with %v.
type recordingObs struct {
	noopLogger
	noopMetrics
	mu    sync.Mutex
	lines []string
}

func (o *recordingObs) add(kind, msg string, args ...any) {
	o.mu.Lock()
	defer o.mu.Unlock()
	// Render every argument as %v and as %s: fmt.Sprint prints a []byte or
	// json.RawMessage as numbers, which would hide a leaked payload from a
	// substring check. A real logger (slog, zap) renders it as text.
	var b strings.Builder
	b.WriteString(kind + " " + msg)
	for _, a := range args {
		fmt.Fprintf(&b, " %v|%s", a, a)
	}
	o.lines = append(o.lines, b.String())
}

func (o *recordingObs) Debug(m string, a ...any)      { o.add("debug", m, a...) }
func (o *recordingObs) Info(m string, a ...any)       { o.add("info", m, a...) }
func (o *recordingObs) Warn(m string, a ...any)       { o.add("warn", m, a...) }
func (o *recordingObs) Error(m string, a ...any)      { o.add("error", m, a...) }
func (o *recordingObs) DebugAsync(m string, a ...any) { o.add("debug", m, a...) }
func (o *recordingObs) InfoAsync(m string, a ...any)  { o.add("info", m, a...) }
func (o *recordingObs) WarnAsync(m string, a ...any)  { o.add("warn", m, a...) }
func (o *recordingObs) ErrorAsync(m string, a ...any) { o.add("error", m, a...) }

func (o *recordingObs) IncEnqueue(job, status string) { o.add("metric", "enqueue", job, status) }
func (o *recordingObs) IncDequeue(job string)         { o.add("metric", "dequeue", job) }
func (o *recordingObs) IncComplete(job, status string) {
	o.add("metric", "complete", job, status)
}
func (o *recordingObs) ObserveDuration(job string, d float64) { o.add("metric", "duration", job, d) }
func (o *recordingObs) ObserveOutcome(name, outcome string) {
	o.add("metric", "outcome", name, outcome)
}
func (o *recordingObs) IncHandlerFailure(job, outcome string) {
	o.add("metric", "handler_failure", job, outcome)
}
func (o *recordingObs) ObserveSettlement(job, decision, outcome string, s float64) {
	o.add("metric", "settlement", job, decision, outcome, s)
}

// Tracer side: span names, header carriers and recorded events.
func (o *recordingObs) Start(ctx context.Context, op string, carrier Headers) (context.Context, func()) {
	o.add("trace", "start", op) // carrier is propagation input, never recorded text
	return ctx, func() {}
}
func (o *recordingObs) RecordEvent(_ context.Context, name string, attrs map[string]string) {
	o.add("trace", "event", name, attrs)
}

func (o *recordingObs) text() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return strings.Join(o.lines, "\n")
}

func assertNoCanary(t *testing.T, what string, obs *recordingObs) {
	t.Helper()
	text := obs.text()
	for _, c := range allCanaries {
		if strings.Contains(text, c) {
			t.Fatalf("%s: canary %q reached an observability channel:\n%s", what, c, text)
		}
	}
	if text == "" {
		t.Fatalf("%s: nothing was recorded, so the test proves nothing", what)
	}
}

func canaryEnvelope(payload string, headers Headers) []byte {
	b, _ := json.Marshal(Envelope{
		V: 3, ID: "job-1", Kind: TaskTopology, Type: "task",
		Payload: json.RawMessage(payload), Attempt: 1, MaxAttempts: 3,
		CreatedAt: time.Now().UnixMilli(), Headers: headers,
	})
	return b
}

func runWithObs(t *testing.T, cfgFn func(*Config), data []byte, deliveryCount int, handler Handler) *recordingObs {
	t.Helper()
	obs := &recordingObs{}
	cfg := DefaultConfig()
	cfg.ProcessTimeout = time.Hour
	cfg.RetryPolicy = ConstantBackoff{}
	cfg.Logger, cfg.Metrics, cfg.Tracer = obs, obs, obs
	if cfgFn != nil {
		cfgFn(&cfg)
	}
	eng := newEngine(cfg, nil, NewCodec(nil))
	d := &attemptDelivery{message: transport.Message{ID: "job-1", Type: "task", Payload: data}, deliveryCount: deliveryCount}
	eng.processDelivery(TaskTopology, "task", "", handler, d, 3)
	return obs
}

func TestObservabilityNeverCarriesPayloadHeaderErrorOrPanic(t *testing.T) {
	good := canaryEnvelope(`{"password":"`+canaryPayload+`"}`, Headers{"authorization": canaryHeader})
	cases := map[string]struct {
		data     []byte
		delivery int
		handler  Handler
	}{
		"handler error": {good, 1, func(context.Context, Job) error { return errors.New("db password is " + canaryError) }},
		"handler error after retries exhausted": {
			canaryEnvelope(`{"password":"`+canaryPayload+`"}`, Headers{"authorization": canaryHeader}), 3,
			func(context.Context, Job) error { return errors.New(canaryError) }},
		"permanent error": {good, 1, func(context.Context, Job) error {
			return MarkPermanent(errors.New("token " + canaryError))
		}},
		"retry after":    {good, 1, func(context.Context, Job) error { return MarkRetryAfter(errors.New(canaryError), time.Second) }},
		"skip":           {good, 1, func(context.Context, Job) error { return MarkSkip(canaryError) }},
		"handler panic":  {good, 1, func(context.Context, Job) error { panic("boom " + canaryPanic) }},
		"panic with err": {good, 1, func(context.Context, Job) error { panic(fmt.Errorf("wrapped %s", canaryPanic)) }},
		"malformed envelope (payload in body)": {
			[]byte(`{"v":3,"payload":"` + canaryPayload + `" oops}`), 1, func(context.Context, Job) error { return nil }},
		"v2 envelope with bad field": {
			[]byte(`{"v":2,"attempt":"` + canaryPayload + `"}`), 1, func(context.Context, Job) error { return nil }},
		"invalid header value": {
			canaryEnvelope(`{}`, Headers{"k": canaryHeader + "\x00"}), 1, func(context.Context, Job) error { return nil }},
		"poison (delivery count beyond limit)": {
			canaryEnvelope(`{"p":"`+canaryPayload+`"}`, Headers{"h": canaryHeader}), 9,
			func(context.Context, Job) error { return errors.New(canaryError) }},
		"envelope for another type": {
			func() []byte {
				b, _ := json.Marshal(Envelope{V: 3, ID: "job-1", Kind: TaskTopology, Type: "other-" + canaryPayload, Payload: json.RawMessage(`{}`), Attempt: 1, MaxAttempts: 3, CreatedAt: time.Now().UnixMilli()})
				return b
			}(), 1, func(context.Context, Job) error { return nil }},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			obs := runWithObs(t, nil, tc.data, tc.delivery, tc.handler)
			assertNoCanary(t, name, obs)
		})
	}
}

// The retry-encode failure path logs. json.Marshal's error text quotes the first
// offending byte of the payload ("invalid character 'X' ..."), so even a one
// character leak counts. The offending rune below is unique to the test.
//
// Not reachable through processDelivery today: validateEnvelopeRoute runs
// json.Valid on the payload before any retry, so prepareRetry only ever sees
// valid JSON. The test calls prepareRetry directly as defense in depth.
func TestRetryEncodeFailureLogDoesNotQuotePayload(t *testing.T) {
	const leakRune = "\u03a9" // Omega: appears in no log message or field name
	for name, payload := range map[string]string{
		"offending first byte": leakRune + `{"password":"` + canaryPayload + `"}`,
		"syntax error inside":  `{"password":"` + canaryPayload + `" ` + leakRune + `}`,
	} {
		t.Run(name, func(t *testing.T) {
			obs := &recordingObs{}
			cfg := DefaultConfig()
			cfg.Logger = obs
			eng := newEngine(cfg, nil, NewCodec(nil))
			env := &Envelope{V: 3, ID: "job-1", Kind: TaskTopology, Type: "task", Attempt: 1, MaxAttempts: 3, Payload: json.RawMessage(payload)}
			_, ok := eng.prepareRetry(transport.Decision{Kind: transport.DecisionRetry, RetryAt: time.Now()}, env, transport.Message{ID: "job-1"}, 1, "job-1")
			if ok {
				t.Fatal("prepareRetry succeeded on an unencodable envelope; the test cannot reach the log line")
			}
			text := obs.text()
			if !strings.Contains(text, "failed to encode envelope for retry") {
				t.Fatalf("expected the encode-failure log line, got:\n%s", text)
			}
			if strings.Contains(text, leakRune) || strings.Contains(text, canaryPayload) || strings.Contains(text, "invalid character") {
				t.Fatalf("the log line quotes payload bytes from the JSON error:\n%s", text)
			}
		})
	}
}

// Settlement failure logs the decision and the error type only.
func TestSettlementFailureLogCarriesNoErrorText(t *testing.T) {
	obs := &recordingObs{}
	cfg := DefaultConfig()
	cfg.ProcessTimeout = time.Hour
	cfg.RetryPolicy = ConstantBackoff{}
	cfg.SettleRetries = 1
	cfg.Logger, cfg.Metrics, cfg.Tracer = obs, obs, obs
	eng := newEngine(cfg, nil, NewCodec(nil))
	d := &canarySettleDelivery{
		attemptDelivery: attemptDelivery{message: transport.Message{ID: "job-1", Type: "task", Payload: canaryEnvelope(`{"a":"`+canaryPayload+`"}`, Headers{"h": canaryHeader})}, deliveryCount: 1},
		err:             errors.New("broker said " + canaryError),
	}
	eng.processDelivery(TaskTopology, "task", "", func(context.Context, Job) error { return nil }, d, 3)
	assertNoCanary(t, "settlement failure", obs)
	if !strings.Contains(obs.text(), "settlement failed") {
		t.Fatalf("expected a settlement-failure log line, got:\n%s", obs.text())
	}
}

type canarySettleDelivery struct {
	attemptDelivery
	err error
}

func (d *canarySettleDelivery) Settle(context.Context, transport.Decision) error { return d.err }
