package eventbus

import (
	"fmt"
	"testing"
)

// Regression test for a panic in github.com/goccy/go-json v0.10.6, found by
// FuzzCodecDecode: decoding a struct from a truncated object whose key ends in
// a lone backslash read past the buffer ("index out of range [10] with length
// 7"). The panic was intermittent, so the input is replayed many times.
// eventbus now uses encoding/json.
func TestCodecDecodeTruncatedEscapedKeyDoesNotPanic(t *testing.T) {
	input := []byte("{\"\\00\\")
	codec := NewCodec(nil)
	panics := 0
	var first any
	for range 100000 {
		func() {
			defer func() {
				if r := recover(); r != nil {
					panics++
					if first == nil {
						first = r
					}
				}
			}()
			_, _ = codec.Decode(append([]byte(nil), input...))
		}()
	}
	if panics > 0 {
		t.Fatalf("Codec.Decode panicked %d/100000 times on malformed input; first: %v", panics, fmt.Sprint(first))
	}
}
