package slog

import (
	"bytes"
	stdslog "log/slog"
	"strings"
	"testing"
)

func TestLoggerWritesEveryLevelWithArgs(t *testing.T) {
	var buf bytes.Buffer
	l := New(stdslog.New(stdslog.NewTextHandler(&buf, &stdslog.HandlerOptions{Level: stdslog.LevelDebug})))
	l.Debug("d", "k", 1)
	l.Info("i", "k", 2)
	l.Warn("w", "k", 3)
	l.Error("e", "k", 4)
	l.DebugAsync("da", "k", 5)
	l.InfoAsync("ia", "k", 6)
	l.WarnAsync("wa", "k", 7)
	l.ErrorAsync("ea", "k", 8)
	out := buf.String()
	for _, want := range []string{
		"level=DEBUG msg=d k=1", "level=INFO msg=i k=2", "level=WARN msg=w k=3", "level=ERROR msg=e k=4",
		"level=DEBUG msg=da k=5", "level=INFO msg=ia k=6", "level=WARN msg=wa k=7", "level=ERROR msg=ea k=8",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("output missing %q:\n%s", want, out)
		}
	}
}

func TestNilLoggerFallsBackToDefault(t *testing.T) {
	// Must not panic.
	New(nil).Info("fallback")
}
