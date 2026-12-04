package ginlog

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/thanhbvha/go-common/v2/logger"
)

func TestAccessLogUsesValidatedRequestID(t *testing.T) {
	gin.SetMode(gin.TestMode)
	var buf bytes.Buffer
	l := logger.New(logger.Options{Writer: &buf})
	logger.SetDefault(l)
	t.Cleanup(func() { logger.SetDefault(nil); l.Close() })

	router := gin.New()
	router.Use(RequestIDMiddleware(), Middleware())
	router.GET("/", func(c *gin.Context) { c.Status(http.StatusNoContent) })
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	req.Header.Set("X-Request-ID", strings.Repeat("a", 129))
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, req)

	var rec struct{ Entry logger.LogEntry }
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatal(err)
	}
	if want := recorder.Header().Get("X-Request-ID"); want == "" || rec.Entry.RequestID != want {
		t.Fatalf("logged request_id = %q, response header = %q", rec.Entry.RequestID, want)
	}
}
