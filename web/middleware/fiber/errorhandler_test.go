package fibermw

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v2"
)

func TestErrorHandlerUnwrapsWrappedFiberError(t *testing.T) {
	app := fiber.New(fiber.Config{ErrorHandler: ErrorHandler})
	app.Get("/error", func(*fiber.Ctx) error {
		return fmt.Errorf("auth: %w", fiber.ErrUnauthorized)
	})

	resp, err := app.Test(httptest.NewRequest(http.MethodGet, "/error", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("status = %d", resp.StatusCode)
	}
}

func TestErrorHandlerMasksInternalFiberError(t *testing.T) {
	const secret = "database password is secret"
	app := fiber.New(fiber.Config{ErrorHandler: ErrorHandler})
	app.Get("/error", func(*fiber.Ctx) error {
		return fiber.NewError(http.StatusInternalServerError, secret)
	})

	resp, err := app.Test(httptest.NewRequest(http.MethodGet, "/error", nil))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusInternalServerError {
		t.Fatalf("status = %d", resp.StatusCode)
	}
	var body map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		t.Fatal(err)
	}
	message, _ := body["message"].(string)
	if strings.Contains(message, secret) {
		t.Fatalf("response exposed internal error detail: %q", message)
	}
}
