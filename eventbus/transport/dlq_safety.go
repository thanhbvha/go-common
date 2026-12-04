package transport

import (
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	MaxDLQReasonBytes        = 64
	MaxDLQErrorCodeBytes     = 64
	MaxEncodedDLQRecordBytes = 2 * 1024 * 1024
	// MaxDLQDetailBytes bounds Decision.Detail / DeadLetter.Detail.
	MaxDLQDetailBytes = 512
)

// SanitizeDLQDetail makes an application-supplied detail safe to store: it
// drops invalid UTF-8 and control characters (including newlines, so a record
// cannot forge extra log lines) and cuts the result to MaxDLQDetailBytes on a
// rune boundary. It cannot judge the content: keeping secrets out of the text
// is the Redactor's job.
func SanitizeDLQDetail(detail string) string {
	if detail == "" {
		return ""
	}
	var b strings.Builder
	for _, r := range detail {
		if r == utf8.RuneError || unicode.IsControl(r) {
			continue
		}
		if b.Len()+utf8.RuneLen(r) > MaxDLQDetailBytes {
			break
		}
		b.WriteRune(r)
	}
	return strings.TrimSpace(b.String())
}

// NormalizeDecisionMetadata returns bounded fixed-code metadata suitable for
// logs and durable DLQ records. Cause is deliberately never rendered.
func NormalizeDecisionMetadata(decision Decision) (reason, errorCode string) {
	reason = normalizeMetadataCode(decision.Reason, "delivery_failure", MaxDLQReasonBytes)
	errorCode = normalizeMetadataCode(decision.ErrorCode, "delivery_error", MaxDLQErrorCodeBytes)
	return reason, errorCode
}

func normalizeMetadataCode(value, fallback string, limit int) string {
	if value == "" || len(value) > limit || strings.TrimSpace(value) != value {
		return fallback
	}
	for _, r := range value {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' || r == '-' || r == '.' {
			continue
		}
		return fallback
	}
	return value
}
