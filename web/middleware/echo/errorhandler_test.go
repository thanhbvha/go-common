package echomw

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/labstack/echo/v4"
)

func TestErrorHandlerUnwrapsWrappedHTTPError(t *testing.T) {
	server := echo.New()
	server.HTTPErrorHandler = ErrorHandler
	server.GET("/error", func(echo.Context) error {
		return fmt.Errorf("auth: %w", echo.ErrUnauthorized)
	})

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/error", nil))

	if recorder.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d", recorder.Code)
	}
}

func TestErrorHandlerAcceptsNonStringHTTPErrorMessage(t *testing.T) {
	const secret = "database password is secret"
	server := echo.New()
	server.HTTPErrorHandler = ErrorHandler
	server.GET("/error", func(echo.Context) error {
		return echo.NewHTTPError(http.StatusInternalServerError, map[string]string{"detail": secret})
	})

	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/error", nil))

	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("status = %d", recorder.Code)
	}
	var body map[string]any
	if err := json.Unmarshal(recorder.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	message, _ := body["message"].(string)
	if strings.Contains(message, secret) {
		t.Fatalf("response exposed internal error detail: %q", message)
	}
}
