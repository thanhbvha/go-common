package fiberlog

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/thanhbvha/go-common/v2/logger"
)

func serveAndReadLog(t *testing.T, handler fiber.Handler, requestID string) (int, string, logger.LogEntry) {
	t.Helper()
	var buf bytes.Buffer
	l := logger.New(logger.Options{Writer: &buf})
	logger.SetDefault(l)
	t.Cleanup(func() { logger.SetDefault(nil); l.Close() })

	app := fiber.New()
	app.Use(RequestIDMiddleware(), Middleware())
	app.Get("/", handler)
	req := httptest.NewRequest("GET", "/", nil)
	if requestID != "" {
		req.Header.Set("X-Request-ID", requestID)
	}
	response, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()

	var rec struct{ Entry logger.LogEntry }
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		t.Fatal(err)
	}
	return response.StatusCode, response.Header.Get("X-Request-ID"), rec.Entry
}

func TestAccessLogUsesValidatedRequestID(t *testing.T) {
	_, want, entry := serveAndReadLog(t, func(c *fiber.Ctx) error { return c.SendStatus(fiber.StatusNoContent) }, strings.Repeat("a", 129))
	if want == "" || entry.RequestID != want {
		t.Fatalf("logged request_id = %q, response header = %q", entry.RequestID, want)
	}
}

func TestAccessLogStatusMatchesErrorResponse(t *testing.T) {
	for name, tc := range map[string]struct {
		err  error
		want int
	}{
		"fiber error": {fiber.NewError(fiber.StatusNotFound, "nope"), fiber.StatusNotFound},
		"plain error": {errors.New("boom"), fiber.StatusInternalServerError},
	} {
		t.Run(name, func(t *testing.T) {
			status, _, entry := serveAndReadLog(t, func(*fiber.Ctx) error { return tc.err }, "")
			if status != tc.want || entry.Status != tc.want {
				t.Fatalf("client status = %d, logged status = %d, want %d", status, entry.Status, tc.want)
			}
		})
	}
}
