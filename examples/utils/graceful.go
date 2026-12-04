package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/thanhbvha/go-common/v2/utils/graceful"
)

var errCacheFlush = errors.New("cache flush failed")

// runGracefulExample first shows hook semantics with Execute, then waits for a
// signal or ctx cancellation the way a small command would.
//
// Services built on foundation.App must not use this package: Foundation owns
// the lifecycle and signals. graceful is for standalone programs and tools.
func runGracefulExample(ctx context.Context, w io.Writer) error {
	fmt.Fprintln(w, "\n--- Graceful shutdown ---")
	if err := runHookSemantics(w); err != nil {
		return err
	}

	fmt.Fprintln(w, "Press Ctrl+C to run cleanup hooks (press it again to force exit if a hook hangs)...")
	shutdown := graceful.NewShutdown(5 * time.Second)
	shutdown.Register(func(ctx context.Context) error {
		fmt.Fprintln(w, "Closing database...")
		return waitFor(ctx, 500*time.Millisecond)
	})
	shutdown.Register(func(ctx context.Context) error {
		fmt.Fprintln(w, "Stopping HTTP server...")
		return waitFor(ctx, 500*time.Millisecond)
	})
	return shutdown.WaitContext(ctx)
}

// runHookSemantics covers LIFO order, error joining, panic recovery, the shared
// timeout and repeat calls. Execute runs hooks directly, without signals.
func runHookSemantics(w io.Writer) error {
	shutdown := graceful.NewShutdown(200 * time.Millisecond)
	shutdown.Register(func(context.Context) error {
		fmt.Fprintln(w, "hook 0: close database (runs last)")
		return nil
	})
	shutdown.Register(func(context.Context) error {
		fmt.Fprintln(w, "hook 1: flush cache")
		return errCacheFlush
	})
	shutdown.Register(func(context.Context) error {
		fmt.Fprintln(w, "hook 2: panicking hook")
		panic("boom")
	})
	shutdown.Register(func(ctx context.Context) error {
		fmt.Fprintln(w, "hook 3: stop server (runs first), blocks until the shared deadline")
		<-ctx.Done()
		return ctx.Err()
	})

	err := shutdown.Execute()
	switch {
	case err == nil:
		return errors.New("expected hook errors")
	case !errors.Is(err, errCacheFlush), !errors.Is(err, context.DeadlineExceeded):
		return fmt.Errorf("joined error lost a cause: %w", err)
	}
	fmt.Fprintf(w, "Joined errors (%d hooks failed):\n  %s\n", 3, strings.ReplaceAll(err.Error(), "\n", "\n  "))

	// A second call returns the same result and does not run the hooks again.
	if again := shutdown.Execute(); again.Error() != err.Error() {
		return errors.New("repeat Execute must return the first result")
	}
	fmt.Fprintln(w, "Repeat Execute: same error, hooks not run twice")

	// Registering after shutdown started is a programming error and panics.
	registered := func() (panicked bool) {
		defer func() { panicked = recover() != nil }()
		shutdown.Register(func(context.Context) error { return nil })
		return false
	}()
	fmt.Fprintf(w, "Register after shutdown panics: %v\n", registered)
	return nil
}

func waitFor(ctx context.Context, duration time.Duration) error {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
