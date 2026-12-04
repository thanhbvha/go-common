package echolog

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v4"
	"github.com/thanhbvha/go-common/v2/logger"
)

func serveAndReadLog(t *testing.T, handler echo.HandlerFunc, requestID string) (*httptest.ResponseRecorder, logger.LogEntry) {
	t.Helper()
	var buf bytes.Buffer
	l := logger.New(logger.Options{Writer: &buf})
	logger.SetDefault(l)
	t.Cleanup(func() { logger.SetDefault(nil); l.Close() })

	server := echo.New()
	server.Use(RequestIDMiddleware(), Middleware())
	server.GET("/", handler)
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	if requestID != "" {
		req.Header.Set("X-Request-ID", requestID)
	}
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)

	var rec struct{ Entry logger.LogEntry }
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatal(err)
	}
	return recorder, rec.Entry
}

func TestAccessLogUsesValidatedRequestID(t *testing.T) {
	recorder, entry := serveAndReadLog(t, func(c echo.Context) error { return c.NoContent(http.StatusNoContent) }, strings.Repeat("a", 129))
	if want := recorder.Header().Get("X-Request-ID"); want == "" || entry.RequestID != want {
		t.Fatalf("logged request_id = %q, response header = %q", entry.RequestID, want)
	}
}

func TestAccessLogStatusMatchesErrorResponse(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want int
	}{
		"http error":  {echo.NewHTTPError(http.StatusNotFound, "nope"), http.StatusNotFound},
		"plain error": {errors.New("boom"), http.StatusInternalServerError},
	} {
		t.Run(name, func(t *testing.T) {
			recorder, entry := serveAndReadLog(t, func(echo.Context) error { return tc.err }, "")
			if recorder.Code != tc.want || entry.Status != tc.want {
				t.Fatalf("client status = %d, logged status = %d, want %d", recorder.Code, entry.Status, tc.want)
			}
		})
	}
}
