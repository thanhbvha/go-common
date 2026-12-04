package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gofiber/fiber/v2"
	"github.com/labstack/echo/v4"
	"github.com/thanhbvha/go-common/v2/auth"
	echoauth "github.com/thanhbvha/go-common/v2/auth/middleware/echo"
	fiberauth "github.com/thanhbvha/go-common/v2/auth/middleware/fiber"
	ginauth "github.com/thanhbvha/go-common/v2/auth/middleware/gin"
	nethttpauth "github.com/thanhbvha/go-common/v2/auth/middleware/nethttp"
)

// serve sends one request through authentication, then authorization, and
// reports the status and whether the protected handler ran.
type serve func(t *testing.T, manager *auth.Manager, token string, roles []string) (status int, reached bool, challenge string)

func authorizeAdapters() map[string]serve {
	return map[string]serve{
		"nethttp": func(t *testing.T, m *auth.Manager, token string, roles []string) (int, bool, string) {
			reached := false
			handler := nethttpauth.Middleware(m)(nethttpauth.RequireRole(roles...)(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				reached = true
				w.WriteHeader(204)
			})))
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, bearer(token))
			return rec.Code, reached, rec.Header().Get("WWW-Authenticate")
		},
		"gin": func(t *testing.T, m *auth.Manager, token string, roles []string) (int, bool, string) {
			gin.SetMode(gin.TestMode)
			reached := false
			app := gin.New()
			app.Use(ginauth.Middleware(m), ginauth.RequireRole(roles...))
			app.GET("/", func(c *gin.Context) { reached = true; c.Status(204) })
			rec := httptest.NewRecorder()
			app.ServeHTTP(rec, bearer(token))
			return rec.Code, reached, rec.Header().Get("WWW-Authenticate")
		},
		"echo": func(t *testing.T, m *auth.Manager, token string, roles []string) (int, bool, string) {
			reached := false
			app := echo.New()
			app.Use(echoauth.Middleware(m), echoauth.RequireRole(roles...))
			app.GET("/", func(c echo.Context) error { reached = true; return c.NoContent(204) })
			rec := httptest.NewRecorder()
			app.ServeHTTP(rec, bearer(token))
			return rec.Code, reached, rec.Header().Get("WWW-Authenticate")
		},
		"fiber": func(t *testing.T, m *auth.Manager, token string, roles []string) (int, bool, string) {
			reached := false
			app := fiber.New()
			app.Use(fiberauth.Middleware(m), fiberauth.RequireRole(roles...))
			app.Get("/", func(c *fiber.Ctx) error { reached = true; return c.SendStatus(204) })
			resp, err := app.Test(bearer(token))
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			return resp.StatusCode, reached, resp.Header.Get("WWW-Authenticate")
		},
	}
}

func bearer(token string) *http.Request {
	r := httptest.NewRequest("GET", "/", nil)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	return r
}

func TestRequireRoleAcrossAdapters(t *testing.T) {
	manager, err := auth.NewManagerWithOptions(auth.ManagerOptions{SecretKey: strings.Repeat("s", 32), Issuer: "i", Audience: []string{"a"}})
	if err != nil {
		t.Fatal(err)
	}
	issue := func(role string) string {
		token, err := manager.GenerateToken(auth.UserInfo{ID: "u", Role: role}, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		return token
	}
	for name, run := range authorizeAdapters() {
		t.Run(name, func(t *testing.T) {
			for _, tc := range []struct {
				label     string
				token     string
				roles     []string
				want      int
				reached   bool
				challenge string
			}{
				{"matching role", issue("admin"), []string{"admin"}, 204, true, ""},
				{"one of several", issue("editor"), []string{"admin", "editor"}, 204, true, ""},
				{"wrong role", issue("user"), []string{"admin"}, 403, false, ""},
				{"case differs", issue("Admin"), []string{"admin"}, 403, false, ""},
				{"token without a role", issue(""), []string{"admin"}, 403, false, ""},
				{"no token stops in authentication", "", []string{"admin"}, 401, false, "Bearer"},
			} {
				status, reached, challenge := run(t, manager, tc.token, tc.roles)
				if status != tc.want || reached != tc.reached || challenge != tc.challenge {
					t.Errorf("%s: status=%d reached=%v challenge=%q, want %d %v %q", tc.label, status, reached, challenge, tc.want, tc.reached, tc.challenge)
				}
			}
		})
	}
}

// Authorize must fail closed when it is mounted without an authentication
// middleware in front of it, or against the wrong identity type.
func TestAuthorizeFailsClosedWhenMiswired(t *testing.T) {
	deny := func(*auth.UserInfo) bool { return true }
	t.Run("nethttp without authentication", func(t *testing.T) {
		reached := false
		h := nethttpauth.Authorize(deny)(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { reached = true }))
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, bearer(""))
		if rec.Code != 401 || reached || rec.Header().Get("WWW-Authenticate") != "Bearer" {
			t.Fatalf("status=%d reached=%v", rec.Code, reached)
		}
	})
	t.Run("gin wrong identity type", func(t *testing.T) {
		gin.SetMode(gin.TestMode)
		reached := false
		app := gin.New()
		app.Use(ginauth.Middleware(mustManager(t)), ginauth.Authorize(func(string) bool { return true }))
		app.GET("/", func(c *gin.Context) { reached = true })
		token, _ := mustManager(t).GenerateToken(auth.UserInfo{ID: "u", Role: "admin"}, time.Hour)
		rec := httptest.NewRecorder()
		app.ServeHTTP(rec, bearer(token))
		if rec.Code != 403 || reached {
			t.Fatalf("status=%d reached=%v", rec.Code, reached)
		}
	})
	t.Run("constructors reject empty policy", func(t *testing.T) {
		for name, build := range map[string]func(){
			"nethttp role":      func() { nethttpauth.RequireRole() },
			"gin role":          func() { ginauth.RequireRole() },
			"echo role":         func() { echoauth.RequireRole() },
			"fiber role":        func() { fiberauth.RequireRole() },
			"nethttp authorize": func() { nethttpauth.Authorize[*auth.UserInfo](nil) },
			"gin authorize":     func() { ginauth.Authorize[*auth.UserInfo](nil) },
		} {
			func() {
				defer func() {
					if recover() == nil {
						t.Errorf("%s accepted an empty policy", name)
					}
				}()
				build()
			}()
		}
	})
}

func mustManager(t *testing.T) *auth.Manager {
	t.Helper()
	m, err := auth.NewManagerWithOptions(auth.ManagerOptions{SecretKey: strings.Repeat("s", 32), Issuer: "i", Audience: []string{"a"}})
	if err != nil {
		t.Fatal(err)
	}
	return m
}
