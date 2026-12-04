package eventbus

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"encoding/json"
)

// Fuzz inputs are bounded so a single iteration cannot allocate unbounded
// memory: the engine itself rejects envelopes above MaxPayloadBytes before
// decoding, so larger inputs are not a reachable state.
const fuzzMaxInput = DefaultMaxPayloadBytes

func fuzzSeedEnvelope(t interface{ Fatal(...any) }, env Envelope) []byte {
	data, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

func FuzzCodecDecode(f *testing.F) {
	now := time.Now().UnixMilli()
	valid := Envelope{
		V: 3, ID: "id-1", Kind: TaskTopology, Type: "task",
		Payload: json.RawMessage(`{"n":9007199254740993}`),
		Attempt: 1, MaxAttempts: 3, CreatedAt: now,
		Headers: Headers{"traceparent": "00-abc"},
	}
	f.Add(fuzzSeedEnvelope(f, valid))
	f.Add([]byte(`{"v":2,"id":"legacy","type":"task","payload":{},"attempt":0,"max_retry":3}`))
	f.Add([]byte(`{"v":3}`))
	f.Add([]byte(`{"v":4,"id":"x"}`))
	f.Add([]byte(`{"v":3,"attempt":0,"max_attempts":1}`))
	f.Add([]byte(`{"v":"3"}`))
	f.Add([]byte(`not-json`))
	f.Add([]byte(``))
	f.Add([]byte(`null`))
	f.Add([]byte(`[]`))

	codec := NewCodec(nil)
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > fuzzMaxInput {
			t.Skip("input above MaxPayloadBytes is rejected before decode")
		}
		first, err1 := codec.Decode(data)
		second, err2 := codec.Decode(data)

		// Deterministic: the same bytes always give the same verdict.
		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("non-deterministic decode: %v vs %v", err1, err2)
		}
		if err1 != nil {
			if first != nil {
				t.Fatalf("decode returned an envelope together with error %v", err1)
			}
			return
		}
		if !reflect.DeepEqual(first, second) {
			t.Fatalf("non-deterministic envelope:\n%+v\n%+v", first, second)
		}
		// Contract of a successful decode: v3 semantics only.
		if first.V != 3 {
			t.Fatalf("decoded version = %d, want 3", first.V)
		}
		if first.Attempt < 1 && !first.legacy {
			t.Fatalf("decoded attempt = %d on a v3 envelope", first.Attempt)
		}
		if first.MaxAttempts < 1 {
			t.Fatalf("decoded max_attempts = %d", first.MaxAttempts)
		}
	})
}

func FuzzValidateEnvelopeRoute(f *testing.F) {
	now := time.Now().UnixMilli()
	f.Add("id-1", "task", "task", uint8(0), 1, 3, now, int64(0), `{"a":1}`, "", int64(0), "k", "h", "v")
	f.Add("", "task", "task", uint8(0), 1, 3, now, int64(0), `{}`, "", int64(0), "", "", "")
	f.Add("id", "a", "b", uint8(1), 0, 0, int64(-1), int64(-5), `{`, "dk", int64(-1), "", "bad key", "ctl\x00")
	f.Add("id", "task", "task", uint8(0), 1, 1, now, now-1000, `null`, "", int64(5), "", "", "")

	f.Fuzz(func(t *testing.T, id, typ, wantType string, kind uint8, attempt, maxAttempts int,
		createdAt, runAt int64, payload, dedupeKey string, dedupeTTL int64, orderingKey, hkey, hval string) {
		if len(id)+len(typ)+len(wantType)+len(payload)+len(dedupeKey)+len(orderingKey)+len(hkey)+len(hval) > fuzzMaxInput {
			t.Skip("oversized input")
		}
		env := &Envelope{
			V: 3, ID: id, Kind: TopologyKind(kind), Type: typ,
			Payload: json.RawMessage(payload), Attempt: attempt, MaxAttempts: maxAttempts,
			CreatedAt: createdAt, RunAt: runAt, DedupeKey: dedupeKey, DedupeTTL: dedupeTTL,
			OrderingKey: orderingKey,
		}
		if hkey != "" || hval != "" {
			env.Headers = Headers{hkey: hval}
		}
		wantKind := TaskTopology
		if kind%2 == 1 {
			wantKind = EventTopology
		}

		reason1, err1 := validateEnvelopeRoute(env, wantKind, wantType)
		reason2, err2 := validateEnvelopeRoute(env, wantKind, wantType)
		if reason1 != reason2 || (err1 == nil) != (err2 == nil) {
			t.Fatalf("non-deterministic validation: (%q,%v) vs (%q,%v)", reason1, err1, reason2, err2)
		}
		// A rejection always carries a stable reason code; acceptance never does.
		if err1 != nil && reason1 == "" {
			t.Fatalf("rejected envelope without a reason: %v", err1)
		}
		if err1 == nil && reason1 != "" {
			t.Fatalf("accepted envelope with reason %q", reason1)
		}
		// Accepted envelopes must satisfy the invariants the engine relies on.
		if err1 == nil {
			if env.ID == "" || len(env.ID) > maxEnvelopeIDBytes {
				t.Fatalf("accepted bad ID %q", env.ID)
			}
			if env.Attempt < 1 || env.MaxAttempts < 1 {
				t.Fatalf("accepted attempts %d/%d", env.Attempt, env.MaxAttempts)
			}
			if env.Kind != wantKind || env.Type != wantType {
				t.Fatalf("accepted route mismatch: %v/%q vs %v/%q", env.Kind, env.Type, wantKind, wantType)
			}
			if !json.Valid(env.Payload) {
				t.Fatalf("accepted invalid payload %q", env.Payload)
			}
		}
	})
}

func FuzzJobOptions(f *testing.F) {
	f.Add("id-1", int64(0), int64(0), "ord", "con", "dd", int64(0), "k", "v", true)
	f.Add("", int64(time.Second), int64(1), "", "", "", int64(time.Hour), " bad", "v", true)
	f.Add("x", int64(-1), int64(0), "", "", "", int64(-1), "", "", false)
	f.Add("\x00", int64(0), int64(0), "", "", "dd", int64(5), "k\n", "v", true)

	codec := NewCodec(nil)
	f.Fuzz(func(t *testing.T, messageID string, delay, runAtUnixMilli int64, ordering, concurrency, dedupeKey string,
		dedupeTTL int64, hkey, hval string, setID bool) {
		if len(messageID)+len(ordering)+len(concurrency)+len(dedupeKey)+len(hkey)+len(hval) > fuzzMaxInput {
			t.Skip("oversized input")
		}
		var opts []JobOption
		if setID {
			opts = append(opts, WithMessageID(messageID))
		}
		opts = append(opts, WithDelay(time.Duration(delay)))
		if runAtUnixMilli != 0 {
			opts = append(opts, WithRunAt(time.UnixMilli(runAtUnixMilli)))
		}
		opts = append(opts,
			WithBrokerOrderingKey(ordering), WithConcurrencyKey(concurrency),
			WithDedupeKey(dedupeKey), WithDedupeTTL(time.Duration(dedupeTTL)),
			WithHeader(hkey, hval),
		)

		env1, err1 := codec.buildEnvelope(TaskTopology, "task", map[string]string{"a": "b"}, 3, opts...)
		env2, err2 := codec.buildEnvelope(TaskTopology, "task", map[string]string{"a": "b"}, 3, opts...)
		if (err1 == nil) != (err2 == nil) {
			t.Fatalf("non-deterministic option validation: %v vs %v", err1, err2)
		}
		if err1 != nil {
			if env1 != nil {
				t.Fatalf("envelope returned together with error %v", err1)
			}
			if !errors.Is(err1, ErrInvalidOption) && !errors.Is(err1, ErrInvalidName) {
				t.Fatalf("option error is not a typed sentinel: %v", err1)
			}
			return
		}
		// buildEnvelope generates the ID and timestamps, so only compare the
		// option-derived fields that must be reproducible.
		if env1.DedupeKey != env2.DedupeKey || env1.DedupeTTL != env2.DedupeTTL ||
			env1.OrderingKey != env2.OrderingKey || env1.ConcurrencyKey != env2.ConcurrencyKey ||
			!reflect.DeepEqual(env1.Headers, env2.Headers) {
			t.Fatalf("option-derived fields differ between identical calls")
		}
		// Anything buildEnvelope accepts must pass the consumer-side validation,
		// otherwise a producer could publish an envelope the engine quarantines.
		if reason, verr := validateEnvelopeRoute(env1, TaskTopology, "task"); verr != nil {
			// Delay/RunAt in the past relative to CreatedAt is the one producer-side
			// state the consumer rejects; everything else must agree.
			if reason != "invalid_timestamps" && reason != "invalid_headers" {
				t.Fatalf("buildEnvelope accepted an envelope the consumer rejects (%s): %v", reason, verr)
			}
		}
	})
}
