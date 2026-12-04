package transport

import (
	"strings"
	"testing"
	"unicode/utf8"
)

func TestSanitizeDLQDetail(t *testing.T) {
	long := strings.Repeat("a", MaxDLQDetailBytes+50)
	multi := strings.Repeat("é", MaxDLQDetailBytes) // 2 bytes each
	for name, tc := range map[string]struct {
		in   string
		want string
	}{
		"empty":             {"", ""},
		"plain":             {"timeout talking to billing", "timeout talking to billing"},
		"newline removed":   {"line one\nline two", "line oneline two"},
		"crlf and tab":      {"a\r\nb\tc", "abc"},
		"nul and esc":       {"a\x00b\x1b[31mc", "ab[31mc"},
		"c1 control":        {"a\u0085b", "ab"},
		"invalid utf8":      {"ok\xff\xfeend", "okend"},
		"trims spaces":      {"  padded  ", "padded"},
		"only controls":     {"\n\t\r", ""},
		"unicode kept":      {"lỗi kết nối", "lỗi kết nối"},
		"cut at the limit":  {long, strings.Repeat("a", MaxDLQDetailBytes)},
		"cut on rune bound": {multi, strings.Repeat("é", MaxDLQDetailBytes/2)},
	} {
		got := SanitizeDLQDetail(tc.in)
		if got != tc.want {
			t.Fatalf("%s: got %q, want %q", name, got, tc.want)
		}
		if len(got) > MaxDLQDetailBytes || !utf8.ValidString(got) {
			t.Fatalf("%s: unsafe result (len %d, valid utf8 %v)", name, len(got), utf8.ValidString(got))
		}
	}
	// Idempotent: records are sanitized on write and again on read.
	once := SanitizeDLQDetail("x\ny" + long)
	if SanitizeDLQDetail(once) != once {
		t.Fatal("SanitizeDLQDetail is not idempotent")
	}
}

func FuzzSanitizeDLQDetail(f *testing.F) {
	for _, seed := range []string{"", "plain", "a\nb", "\xff", strings.Repeat("é", 400), "\u2028\u2029"} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, in string) {
		out := SanitizeDLQDetail(in)
		if len(out) > MaxDLQDetailBytes || !utf8.ValidString(out) {
			t.Fatalf("unsafe output %q", out)
		}
		for _, r := range out {
			if r < 0x20 || r == 0x7f || (r >= 0x80 && r < 0xa0) {
				t.Fatalf("control character %U survived in %q", r, out)
			}
		}
		if SanitizeDLQDetail(out) != out {
			t.Fatalf("not idempotent: %q", out)
		}
	})
}
