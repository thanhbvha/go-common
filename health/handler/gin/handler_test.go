package ginhealth

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/thanhbvha/go-common/v2/health"
)

func TestHandlers(t *testing.T) {
	gin.SetMode(gin.TestMode)
	checker := health.New().WithVersion("v1")
	checker.AddReadinessCheck("database", func(context.Context) error { return errors.New("unavailable") })
	checker.AddLivenessCheck("process", func(context.Context) error { return nil })
	router := gin.New()
	router.GET("/health", Handler(checker))
	router.GET("/ready", ReadyHandler(checker))
	router.GET("/live", LiveHandler(checker))

	for path, want := range map[string]int{"/health": 503, "/ready": 503, "/live": 200} {
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != want {
			t.Fatalf("%s status = %d, want %d, body=%s", path, rec.Code, want, rec.Body)
		}
	}
}
