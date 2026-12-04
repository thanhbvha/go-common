package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
	fiberframework "github.com/gofiber/fiber/v2"
	"github.com/labstack/echo/v4"
	"github.com/thanhbvha/go-common/v2/foundation"
	foundationfiber "github.com/thanhbvha/go-common/v2/foundation/adapter/fiber"
	foundationhttp "github.com/thanhbvha/go-common/v2/foundation/adapter/nethttp"
	"github.com/thanhbvha/go-common/v2/health"
	echohealth "github.com/thanhbvha/go-common/v2/health/handler/echo"
	fiberhealth "github.com/thanhbvha/go-common/v2/health/handler/fiber"
	ginhealth "github.com/thanhbvha/go-common/v2/health/handler/gin"
	nethttphealth "github.com/thanhbvha/go-common/v2/health/handler/nethttp"
)

// newChecker simulates three readiness dependencies (Redis is down) and one
// liveness check. Foundation adds its own "foundation.lifecycle" readiness check.
func newChecker() *health.Checker {
	checker := health.New().WithVersion("v1.2.0").WithTimeout(2 * time.Second)
	checker.AddReadinessCheck("postgresql", delayedCheck(100*time.Millisecond, nil))
	checker.AddReadinessCheck("redis", delayedCheck(50*time.Millisecond, errors.New("dependency unavailable")))
	checker.AddReadinessCheck("mongodb", delayedCheck(150*time.Millisecond, nil))
	checker.AddLivenessCheck("memory", func(context.Context) error { return nil })
	return checker
}

// delayedCheck waits for delay, honoring cancellation and the per-check timeout.
func delayedCheck(delay time.Duration, result error) health.CheckFunc {
	return func(ctx context.Context) error {
		if err := sleep(ctx, delay); err != nil {
			return err
		}
		return result
	}
}

func sleep(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// runStacks serves the same three probes on the chosen HTTP stack. Foundation owns
// the lifecycle and reuses this example's checker through WithHealthChecker.
func runStacks(ctx context.Context, stack, addr string) error {
	checker := newChecker()
	component, err := stackComponent(stack, addr, checker)
	if err != nil {
		return err
	}
	app, err := foundation.New(foundation.Config{
		Name: "health-" + stack, Version: "v1.2.0",
		StartupTimeout: 10 * time.Second, ShutdownTimeout: 10 * time.Second,
	}, foundation.WithHealthChecker(checker))
	if err != nil {
		return err
	}
	if err := app.Register(component); err != nil {
		return err
	}
	fmt.Printf("%s health example on http://%s (Ctrl+C to stop)\n", stack, addr)
	return app.Run(ctx)
}

func stackComponent(stack, addr string, checker *health.Checker) (foundation.Component, error) {
	if stack == "fiber" {
		return foundationfiber.Component("fiber", addr, newFiberRouter(checker)), nil
	}
	handler, err := httpRouter(stack, checker)
	if err != nil {
		return foundation.Component{}, err
	}
	server := &http.Server{Addr: addr, Handler: handler, ReadHeaderTimeout: 5 * time.Second}
	return foundationhttp.Component(stack, server), nil
}

// httpRouter builds the net/http-compatible stacks; Gin and Echo are http.Handlers.
func httpRouter(stack string, checker *health.Checker) (http.Handler, error) {
	switch stack {
	case "nethttp":
		mux := http.NewServeMux()
		mux.Handle("GET /health", nethttphealth.Handler(checker))
		mux.Handle("GET /ready", nethttphealth.ReadyHandler(checker))
		mux.Handle("GET /live", nethttphealth.LiveHandler(checker))
		return mux, nil
	case "gin":
		gin.SetMode(gin.ReleaseMode)
		router := gin.New()
		router.GET("/health", ginhealth.Handler(checker))
		router.GET("/ready", ginhealth.ReadyHandler(checker))
		router.GET("/live", ginhealth.LiveHandler(checker))
		return router, nil
	case "echo":
		e := echo.New()
		e.HideBanner = true
		e.GET("/health", echohealth.Handler(checker))
		e.GET("/ready", echohealth.ReadyHandler(checker))
		e.GET("/live", echohealth.LiveHandler(checker))
		return e, nil
	default:
		return nil, fmt.Errorf("unknown stack %q (use nethttp, fiber, gin, or echo)", stack)
	}
}

func newFiberRouter(checker *health.Checker) *fiberframework.App {
	app := fiberframework.New(fiberframework.Config{
		DisableStartupMessage: true,
		ReadTimeout:           10 * time.Second, // required by the foundation Fiber adapter
	})
	app.Get("/health", fiberhealth.Handler(checker))
	app.Get("/ready", fiberhealth.ReadyHandler(checker))
	app.Get("/live", fiberhealth.LiveHandler(checker))
	return app
}
