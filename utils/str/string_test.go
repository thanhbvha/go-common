package str

import (
	"errors"
	"strings"
	"testing"
)

func TestRandom(t *testing.T) {
	value, err := Random(32)
	if err != nil {
		t.Fatalf("Random() error = %v", err)
	}
	if len(value) != 32 {
		t.Fatalf("len(Random(32)) = %d", len(value))
	}
	if _, err := Random(-1); !errors.Is(err, ErrInvalidLength) {
		t.Fatalf("Random(-1) error = %v", err)
	}
}

// Lengths around the read-buffer size exercise the refill loop.
func TestRandomLengthsAndCharset(t *testing.T) {
	for _, length := range []int{0, 1, 15, 16, 17, 24, 25, 100, 1000, 10000} {
		value, err := Random(length)
		if err != nil {
			t.Fatalf("Random(%d) error = %v", length, err)
		}
		if len(value) != length {
			t.Fatalf("len(Random(%d)) = %d", length, len(value))
		}
		for _, c := range value {
			if !strings.ContainsRune(charset, c) {
				t.Fatalf("Random(%d) has %q outside the charset", length, c)
			}
		}
	}
}

func TestSlugify(t *testing.T) {
	if got := Slugify("Xin chào Việt Nam"); got != "xin-chao-viet-nam" {
		t.Fatalf("Slugify() = %q", got)
	}
}
