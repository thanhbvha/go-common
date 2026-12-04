package middleware

import "testing"

// The key must be injective over (scope, type, id): shifting characters between
// parts must never produce the same key, or two unrelated jobs would share a claim.
func TestIdempotencyKeyIsInjective(t *testing.T) {
	triples := [][3]string{
		{"", "", ""}, {"a", "", ""}, {"", "a", ""}, {"", "", "a"},
		{"a", "bc", "d"}, {"ab", "c", "d"}, {"a", "b", "cd"}, {"abc", "", "d"},
		{"1", "", ""}, {"", "1", ""}, {"1:", "", ""}, {"", "1:", ""}, {"1", ":", ""},
		{"a:b", "c", "d"}, {"a", "b:c", "d"},
	}
	seen := map[string][3]string{}
	for _, tr := range triples {
		k := idempotencyKey(tr[0], tr[1], tr[2])
		if prev, dup := seen[k]; dup {
			t.Fatalf("key %q is shared by %q and %q", k, prev, tr)
		}
		seen[k] = tr
	}
}
