package fiber_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	fiberframework "github.com/gofiber/fiber/v2"
	"github.com/thanhbvha/go-common/v2/foundation"
	"github.com/thanhbvha/go-common/v2/foundation/adapter/fiber"
	"github.com/thanhbvha/go-common/v2/foundation/internal/listen/listentest"
)

func TestComponentServesAndStops(t *testing.T) {
	address := availableAddress(t)
	app := fiberframework.New(fiberframework.Config{DisableStartupMessage: true, ReadTimeout: time.Second})
	app.Get("/", func(c *fiberframework.Ctx) error { return c.SendString("ok") })
	component := fiber.Component("fiber", address, app)
	ctx, cancel := context.WithCancel(t.Context())
	if err := component.Start(ctx); err != nil {
		t.Fatal(err)
	}
	runDone := make(chan error, 1)
	go func() { runDone <- component.Run(ctx) }()

	var response *http.Response
	var err error
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		response, err = http.Get("http://" + address)
		if err == nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil || string(body) != "ok" {
		t.Fatalf("body=%q err=%v", body, err)
	}

	cancel()
	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), time.Second)
	defer shutdownCancel()
	if err := component.Stop(shutdownCtx); err != nil {
		t.Fatal(err)
	}
	if err := <-runDone; err != context.Canceled {
		t.Fatalf("expected canceled run, got %v", err)
	}
}

func TestComponentReportsBindFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	app := fiberframework.New(fiberframework.Config{DisableStartupMessage: true, ReadTimeout: time.Second})
	if err := fiber.Component("fiber", listener.Addr().String(), app).Start(t.Context()); err == nil {
		t.Fatal("expected bind failure")
	}
}

func TestComponentRejectsMissingReadTimeout(t *testing.T) {
	app := fiberframework.New(fiberframework.Config{DisableStartupMessage: true})
	if err := fiber.Component("fiber", "127.0.0.1:0", app).Start(t.Context()); err == nil {
		t.Fatal("expected strict timeout validation failure")
	}
	component := fiber.Component("fiber", "127.0.0.1:0", app, fiber.AllowUnsafeTimeouts())
	if err := component.Start(t.Context()); err != nil {
		t.Fatalf("explicit unsafe timeout opt-out failed: %v", err)
	}
	if err := component.Stop(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestStartupRollbackReleasesListener(t *testing.T) {
	address := availableAddress(t)
	app, err := foundation.New(foundation.Config{Name: "rollback"}, foundation.WithoutSignals())
	if err != nil {
		t.Fatal(err)
	}
	fiberApp := fiberframework.New(fiberframework.Config{DisableStartupMessage: true, ReadTimeout: time.Second})
	if err := app.Register(fiber.Component("fiber", address, fiberApp)); err != nil {
		t.Fatal(err)
	}
	if err := app.Register(foundation.Resource("failure", func(context.Context) error {
		return errors.New("startup failed")
	}, nil)); err != nil {
		t.Fatal(err)
	}
	if err := app.Run(t.Context()); err == nil {
		t.Fatal("expected startup failure")
	}
	listener, err := net.Listen("tcp", address)
	if err != nil {
		t.Fatalf("listener leaked after rollback: %v", err)
	}
	_ = listener.Close()
}

func availableAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address := listener.Addr().String()
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	return address
}

func TestRunReportsServeFailureAfterCancel(t *testing.T) {
	failure := errors.New("accept failed")
	release := listentest.FailAccept(t, failure)
	app := fiberframework.New(fiberframework.Config{DisableStartupMessage: true, ReadTimeout: time.Second})
	component := fiber.Component("fiber", availableAddress(t), app)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := component.Start(ctx); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- component.Run(ctx) }()
	cancel()
	release()
	select {
	case err := <-done:
		if !errors.Is(err, failure) {
			t.Fatalf("real Serve failure was swallowed after cancel: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return")
	}
	_ = component.Stop(t.Context())
}

func TestStopForcesClosedConnectionsAtDeadline(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	app := fiberframework.New(fiberframework.Config{DisableStartupMessage: true, ReadTimeout: time.Second})
	app.Get("/", func(c *fiberframework.Ctx) error {
		close(entered)
		<-release // a handler that ignores cancellation
		return c.SendString("late")
	})
	address := availableAddress(t)
	component := fiber.Component("fiber", address, app)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := component.Start(ctx); err != nil {
		t.Fatal(err)
	}
	go func() { _ = component.Run(ctx) }()
	clientDone := make(chan error, 1)
	go func() {
		response, err := http.Get("http://" + address)
		if err == nil {
			_ = response.Body.Close()
		}
		clientDone <- err
	}()
	<-entered
	stopCtx, stop := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer stop()
	if err := component.Stop(stopCtx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("deadline error lost: %v", err)
	}
	select {
	case err := <-clientDone:
		if err == nil {
			t.Fatal("expected the in-flight request to be cut off")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("connection still open after the shutdown deadline")
	}
}
