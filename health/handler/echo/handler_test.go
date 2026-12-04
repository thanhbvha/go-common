package echohealth

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/labstack/echo/v4"
	"github.com/thanhbvha/go-common/v2/health"
)

func TestHandlers(t *testing.T) {
	checker := health.New().WithVersion("v1")
	checker.AddReadinessCheck("database", func(context.Context) error { return errors.New("unavailable") })
	checker.AddLivenessCheck("process", func(context.Context) error { return nil })
	e := echo.New()
	e.GET("/health", Handler(checker))
	e.GET("/ready", ReadyHandler(checker))
	e.GET("/live", LiveHandler(checker))

	for path, want := range map[string]int{"/health": 503, "/ready": 503, "/live": 200} {
		rec := httptest.NewRecorder()
		e.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != want {
			t.Fatalf("%s status = %d, want %d, body=%s", path, rec.Code, want, rec.Body)
		}
	}
}
