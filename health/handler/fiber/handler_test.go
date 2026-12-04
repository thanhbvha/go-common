package fiberhealth

import (
	"context"
	"errors"
	"net/http/httptest"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/thanhbvha/go-common/v2/health"
)

func TestHandlers(t *testing.T) {
	checker := health.New().WithVersion("v1")
	checker.AddReadinessCheck("database", func(context.Context) error { return errors.New("unavailable") })
	checker.AddLivenessCheck("process", func(context.Context) error { return nil })
	app := fiber.New()
	app.Get("/health", Handler(checker))
	app.Get("/ready", ReadyHandler(checker))
	app.Get("/live", LiveHandler(checker))

	for path, want := range map[string]int{"/health": 503, "/ready": 503, "/live": 200} {
		resp, err := app.Test(httptest.NewRequest("GET", path, nil))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Fatalf("%s status = %d, want %d", path, resp.StatusCode, want)
		}
	}
}
