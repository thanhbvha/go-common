package eventbus

import (
	"encoding/json"
	"fmt"
	"reflect"
	"testing"
	"time"
)

// referenceDecode is the original two-pass Codec.Decode, copied verbatim. It is the oracle
// for the single-pass fast path: for every input, Decode must return the same
// envelope or the same error text as this function.
func referenceDecode(data []byte) (*Envelope, error) {
	var version struct {
		V int `json:"v"`
	}
	if err := json.Unmarshal(data, &version); err != nil {
		return nil, fmt.Errorf("failed to decode envelope: %w", err)
	}
	if version.V == 2 {
		var legacy struct {
			Envelope
			MaxRetry int `json:"max_retry"`
		}
		if err := json.Unmarshal(data, &legacy); err != nil {
			return nil, fmt.Errorf("failed to decode envelope: %w", err)
		}
		legacy.V = 3
		legacy.Kind = TaskTopology
		legacy.Attempt++
		legacy.MaxAttempts = max(legacy.MaxRetry, 1)
		legacy.legacy = true
		return &legacy.Envelope, nil
	}

	var env Envelope
	if err := json.Unmarshal(data, &env); err != nil {
		return nil, fmt.Errorf("failed to decode envelope: %w", err)
	}

	switch env.V {
	case 3:
		if env.Attempt < 1 {
			return nil, fmt.Errorf("invalid envelope attempt: %d", env.Attempt)
		}
		if env.MaxAttempts < 1 {
			return nil, fmt.Errorf("invalid envelope max_attempts: %d", env.MaxAttempts)
		}
	default:
		return nil, fmt.Errorf("unsupported envelope version: %d", env.V)
	}

	return &env, nil
}

func assertDecodeMatchesReference(t testing.TB, c *Codec, data []byte) {
	t.Helper()
	got, gotErr := c.Decode(data)
	want, wantErr := referenceDecode(data)
	if (gotErr == nil) != (wantErr == nil) {
		t.Fatalf("input %q: error = %v, reference error = %v", data, gotErr, wantErr)
	}
	if gotErr != nil {
		if gotErr.Error() != wantErr.Error() {
			t.Fatalf("input %q: error text %q, reference %q", data, gotErr, wantErr)
		}
		if got != nil {
			t.Fatalf("input %q: returned an envelope together with error %v", data, gotErr)
		}
		return
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("input %q:\n got %+v\nwant %+v", data, got, want)
	}
}

// decodeEdgeInputs covers every branch of the old decoder: each version value,
// type errors in the version field and in later fields, v2 with bad fields,
// duplicate keys, case-insensitive keys, and non-object documents.
var decodeEdgeInputs = []string{
	`{"v":3,"id":"a","kind":0,"type":"t","payload":{},"attempt":1,"max_attempts":3,"created_at":1}`,
	`{"v":3,"id":"a","kind":1,"type":"t","payload":{"n":9007199254740993},"attempt":2,"max_attempts":5,"created_at":1,"run_at":9,"headers":{"k":"v"}}`,
	`{"v":2,"id":"a","type":"t","payload":{},"attempt":0,"max_retry":3}`,
	`{"v":2,"id":"a","type":"t","payload":{},"attempt":0,"max_retry":0}`,
	`{"id":"a","v":2,"max_retry":2}`,
	`{"v":2,"id":"a","attempt":"x"}`,
	`{"v":2,"kind":"task","id":"a"}`,
	`{"v":2,"kind":1,"id":"a","type":"t","payload":{},"max_retry":2}`,
	`{"v":2,"v":3,"id":"a"}`,
	`{"v":3,"v":2,"id":"a","max_retry":4}`,
	`{"V":3,"id":"a","attempt":1,"max_attempts":1,"created_at":1}`,
	`{"V":2,"id":"a"}`,
	`{"v":3,"id":"a","attempt":0,"max_attempts":1}`,
	`{"v":3,"id":"a","attempt":1,"max_attempts":0}`,
	`{"v":3,"id":"a","attempt":"x"}`,
	`{"v":3,"id":"a","attempt":-1,"max_attempts":-1}`,
	`{"v":4,"id":"a"}`,
	`{"v":1,"id":"a"}`,
	`{"v":-1}`,
	`{"v":0}`,
	`{"id":"a","payload":{}}`,
	`{"v":"3","id":"a"}`,
	`{"v":3.0,"id":"a"}`,
	`{"v":3.5,"id":"a"}`,
	`{"v":99999999999999999999,"id":"a"}`,
	`{"v":null,"id":"a"}`,
	`{"v":3,"id":"a","payload":nul}`,
	`{"v":3,"id":"a","unknown_field":{"x":[1,2,3]},"attempt":1,"max_attempts":1,"created_at":1}`,
	`{"v":3,"id":"a","content_type":"application/x-protobuf","attempt":1,"max_attempts":1,"created_at":1}`,
	`{"v":3,"id":"a","payload":}`,
	`{"v":3`,
	`{"v":3,"id":"a"} trailing`,
	`{"v":3,"id":"a"}{"v":3}`,
	` {"v":3,"id":"a","attempt":1,"max_attempts":1,"created_at":1} `,
	`[1,2]`,
	`"string"`,
	`12`,
	`true`,
	`null`,
	``,
	`not-json`,
	"\xff\xfe",
	`{"v":3,"id":"\ud800","attempt":1,"max_attempts":1,"created_at":1}`,
}

func TestDecodeMatchesReference(t *testing.T) {
	c := NewCodec(nil)
	for _, in := range decodeEdgeInputs {
		assertDecodeMatchesReference(t, c, []byte(in))
	}
}

// Real encoder output, with and without optional fields, must also match.
func TestDecodeMatchesReferenceOnEncodedEnvelopes(t *testing.T) {
	c := NewCodec(nil)
	for _, opts := range [][]JobOption{
		nil,
		{WithDelay(time.Minute)},
		{WithHeader("traceparent", "00-abc"), WithHeader("k", "v")},
		{WithMessageID("fixed"), WithDedupeKey("d"), WithDedupeTTL(time.Hour)},
		{WithOrderingKey("o"), WithConcurrencyKey("c")},
	} {
		data, _, err := c.EncodeTopology(TaskTopology, "t", map[string]any{"n": int64(9007199254740993), "s": "x"}, 5, opts...)
		if err != nil {
			t.Fatal(err)
		}
		assertDecodeMatchesReference(t, c, data)
	}
}

// FuzzCodecDecodeMatchesReference runs the same equivalence on arbitrary bytes.
// The seeds are the edge inputs above, so `go test` alone exercises them.
func FuzzCodecDecodeMatchesReference(f *testing.F) {
	for _, in := range decodeEdgeInputs {
		f.Add([]byte(in))
	}
	c := NewCodec(nil)
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > fuzzMaxInput {
			t.Skip("input above MaxPayloadBytes is rejected before decode")
		}
		assertDecodeMatchesReference(t, c, data)
	})
}
