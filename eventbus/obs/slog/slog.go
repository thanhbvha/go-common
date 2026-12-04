// Package slog adapts a standard library *slog.Logger to eventbus.Logger. It
// lives in its own subpackage so the eventbus core stays free of the choice.
package slog

import (
	stdslog "log/slog"

	"github.com/thanhbvha/go-common/v2/eventbus"
)

type logger struct{ l *stdslog.Logger }

// New returns an eventbus.Logger that writes to l (the default logger when l is
// nil). args are slog key/value pairs, exactly as the core passes them.
//
// The *Async methods log synchronously: slog has no async contract, so a
// handler that must not block should be wrapped in a buffering handler.
func New(l *stdslog.Logger) eventbus.Logger {
	if l == nil {
		l = stdslog.Default()
	}
	return logger{l}
}

func (g logger) Debug(msg string, args ...any)      { g.l.Debug(msg, args...) }
func (g logger) Info(msg string, args ...any)       { g.l.Info(msg, args...) }
func (g logger) Warn(msg string, args ...any)       { g.l.Warn(msg, args...) }
func (g logger) Error(msg string, args ...any)      { g.l.Error(msg, args...) }
func (g logger) DebugAsync(msg string, args ...any) { g.l.Debug(msg, args...) }
func (g logger) InfoAsync(msg string, args ...any)  { g.l.Info(msg, args...) }
func (g logger) WarnAsync(msg string, args ...any)  { g.l.Warn(msg, args...) }
func (g logger) ErrorAsync(msg string, args ...any) { g.l.Error(msg, args...) }
