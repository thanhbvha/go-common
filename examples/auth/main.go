package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gofiber/fiber/v2"
	"github.com/golang-jwt/jwt/v5"
	"github.com/labstack/echo/v4"

	"github.com/thanhbvha/go-common/v2/auth"
	echoauth "github.com/thanhbvha/go-common/v2/auth/middleware/echo"
	fiberauth "github.com/thanhbvha/go-common/v2/auth/middleware/fiber"
	ginauth "github.com/thanhbvha/go-common/v2/auth/middleware/gin"
	nethttpauth "github.com/thanhbvha/go-common/v2/auth/middleware/nethttp"
	"github.com/thanhbvha/go-common/v2/utils/ctxkey"
	"github.com/thanhbvha/go-common/v2/utils/graceful"
)

const address = ":3000"

const demoUsage = "Auth demo: standard, encrypted, generic, sessions, jwks, or rotation"

func main() {
	demo := flag.String("demo", "standard", demoUsage)
	stack := flag.String("stack", "nethttp", "HTTP stack for the standard demo: nethttp, fiber, gin, or echo")
	flag.Parse()

	var err error
	switch *demo {
	case "standard":
		err = runStandardDemo(*stack)
	case "encrypted":
		err = runEncryptedDemo()
	case "generic":
		err = runGenericDemo()
	case "sessions":
		err = runSessionsDemo()
	case "jwks":
		err = runJWKSDemo()
	case "rotation":
		err = runRotationDemo()
	default:
		err = fmt.Errorf("invalid -demo %q; use standard, encrypted, generic, sessions, jwks, or rotation", *demo)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
}

func newStandardManager(secret string) (*auth.Manager, error) {
	return auth.NewManagerWithOptions(auth.ManagerOptions{
		SecretKey: secret,
		// Issuer and Audience are required: they stop a token minted for another
		// service or purpose from being accepted here. Leave them empty only with
		// AllowUnboundTokens: true, for a deployment that has exactly one purpose.
		Issuer:         exampleIssuer,
		Audience:       []string{exampleAudience},
		Leeway:         30 * time.Second,
		MaxLifetime:    time.Hour,
		MaxTokenSize:   auth.DefaultMaxTokenSize,
		MaxPayloadSize: auth.DefaultMaxPayloadSize,
	})
}

func runStandardDemo(stack string) error {
	secret, err := requiredEnv("AUTH_JWT_SECRET")
	if err != nil {
		return err
	}
	manager, err := newStandardManager(secret)
	if err != nil {
		return fmt.Errorf("configure standard manager: %w", err)
	}

	// The middleware constructors panic on a nil manager, so a wiring mistake
	// stops the process at startup instead of answering 401 to everyone.
	switch stack {
	case "nethttp":
		runHTTPServer("net/http", &http.Server{Addr: address, Handler: newNetHTTPHandler(manager), ReadHeaderTimeout: 5 * time.Second})
	case "fiber":
		runFiber(newFiberApp(manager))
	case "gin":
		runHTTPServer("Gin", &http.Server{Addr: address, Handler: newGinRouter(manager), ReadHeaderTimeout: 5 * time.Second})
	case "echo":
		runEcho(newEchoApp(manager))
	default:
		return fmt.Errorf("invalid -stack %q; use nethttp, fiber, gin, or echo", stack)
	}
	return nil
}

func userFromContext(ctx context.Context) (*auth.UserInfo, bool) {
	value, ok := ctxkey.GetUserInfo(ctx)
	if !ok {
		return nil, false
	}
	user, ok := value.(*auth.UserInfo)
	return user, ok && user != nil
}

func registeredClaimsFromContext(ctx context.Context) (jwt.RegisteredClaims, bool) {
	value, ok := ctxkey.GetAuthClaims(ctx)
	if !ok {
		return jwt.RegisteredClaims{}, false
	}
	claims, ok := value.(jwt.RegisteredClaims)
	return claims, ok
}

func issueToken(manager *auth.Manager, user auth.UserInfo) (string, error) {
	return manager.GenerateToken(user, time.Hour)
}

// Every stack serves the same three routes:
//
//	POST /login?user=alice|bob   issue a token (alice is an admin, bob is not)
//	GET  /api/profile            any authenticated user
//	GET  /api/admin              role "admin" only: 401 without a token, 403 for bob
//
// Authentication (the middleware) and authorization (RequireRole) are separate
// steps: the first proves who the caller is, the second decides what they may do.

func newNetHTTPHandler(manager *auth.Manager) http.Handler {
	authenticate := nethttpauth.Middleware(manager)
	adminOnly := nethttpauth.RequireRole("admin")
	mux := http.NewServeMux()
	mux.HandleFunc("POST /login", func(w http.ResponseWriter, r *http.Request) {
		user, ok := demoUser(r.URL.Query().Get("user"))
		if !ok {
			http.Error(w, "Unknown demo user", http.StatusUnauthorized)
			return
		}
		token, err := issueToken(manager, user)
		if err != nil {
			http.Error(w, http.StatusText(http.StatusInternalServerError), http.StatusInternalServerError)
			return
		}
		setNoStore(w.Header())
		writeJSON(w, http.StatusOK, map[string]string{"access_token": token, "token_type": "Bearer"})
	})
	profile := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		user, ok := userFromContext(r.Context())
		if !ok {
			http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
			return
		}
		claims, _ := registeredClaimsFromContext(r.Context())
		writeJSON(w, http.StatusOK, map[string]any{"user": user, "claims": claims, "stack": "net/http"})
	})
	mux.Handle("GET /api/profile", authenticate(profile))
	mux.Handle("GET /api/admin", authenticate(adminOnly(profile)))
	return mux
}

func newFiberApp(manager *auth.Manager) *fiber.App {
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	app.Post("/login", func(c *fiber.Ctx) error {
		user, ok := demoUser(c.Query("user"))
		if !ok {
			return c.SendStatus(fiber.StatusUnauthorized)
		}
		token, err := issueToken(manager, user)
		if err != nil {
			return c.SendStatus(fiber.StatusInternalServerError)
		}
		c.Set("Cache-Control", "no-store")
		c.Set("Pragma", "no-cache")
		return c.JSON(fiber.Map{"access_token": token, "token_type": "Bearer"})
	})
	profile := func(c *fiber.Ctx) error {
		user, ok := userFromContext(c.UserContext())
		if !ok {
			return c.SendStatus(fiber.StatusUnauthorized)
		}
		claims, _ := registeredClaimsFromContext(c.UserContext())
		return c.JSON(fiber.Map{"user": user, "claims": claims, "stack": "fiber"})
	}
	app.Get("/api/profile", fiberauth.Middleware(manager), profile)
	app.Get("/api/admin", fiberauth.Middleware(manager), fiberauth.RequireRole("admin"), profile)
	return app
}

func newGinRouter(manager *auth.Manager) *gin.Engine {
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	router.POST("/login", func(c *gin.Context) {
		user, ok := demoUser(c.Query("user"))
		if !ok {
			c.Status(http.StatusUnauthorized)
			return
		}
		token, err := issueToken(manager, user)
		if err != nil {
			c.Status(http.StatusInternalServerError)
			return
		}
		c.Header("Cache-Control", "no-store")
		c.Header("Pragma", "no-cache")
		c.JSON(http.StatusOK, gin.H{"access_token": token, "token_type": "Bearer"})
	})
	profile := func(c *gin.Context) {
		user, ok := userFromContext(c.Request.Context())
		if !ok {
			c.Status(http.StatusUnauthorized)
			return
		}
		claims, _ := registeredClaimsFromContext(c.Request.Context())
		c.JSON(http.StatusOK, gin.H{"user": user, "claims": claims, "stack": "gin"})
	}
	router.GET("/api/profile", ginauth.Middleware(manager), profile)
	router.GET("/api/admin", ginauth.Middleware(manager), ginauth.RequireRole("admin"), profile)
	return router
}

func newEchoApp(manager *auth.Manager) *echo.Echo {
	e := echo.New()
	e.HideBanner = true
	e.POST("/login", func(c echo.Context) error {
		user, ok := demoUser(c.QueryParam("user"))
		if !ok {
			return c.NoContent(http.StatusUnauthorized)
		}
		token, err := issueToken(manager, user)
		if err != nil {
			return c.NoContent(http.StatusInternalServerError)
		}
		c.Response().Header().Set("Cache-Control", "no-store")
		c.Response().Header().Set("Pragma", "no-cache")
		return c.JSON(http.StatusOK, map[string]string{"access_token": token, "token_type": "Bearer"})
	})
	profile := func(c echo.Context) error {
		user, ok := userFromContext(c.Request().Context())
		if !ok {
			return c.NoContent(http.StatusUnauthorized)
		}
		claims, _ := registeredClaimsFromContext(c.Request().Context())
		return c.JSON(http.StatusOK, map[string]any{"user": user, "claims": claims, "stack": "echo"})
	}
	e.GET("/api/profile", profile, echoauth.Middleware(manager))
	e.GET("/api/admin", profile, echoauth.Middleware(manager), echoauth.RequireRole("admin"))
	return e
}

func runFiber(app *fiber.App) {
	shutdown := graceful.NewShutdown(10 * time.Second)
	shutdown.Register(func(context.Context) error { return app.Shutdown() })
	go func() {
		fmt.Printf("Fiber auth example listening on http://localhost%s\n", address)
		if err := app.Listen(address); err != nil && !errors.Is(err, http.ErrServerClosed) {
			fmt.Fprintln(os.Stderr, err)
		}
	}()
	if err := shutdown.Wait(); err != nil {
		fmt.Fprintln(os.Stderr, "graceful shutdown:", err)
	}
}

func runEcho(e *echo.Echo) {
	shutdown := graceful.NewShutdown(10 * time.Second)
	shutdown.Register(func(ctx context.Context) error { return e.Shutdown(ctx) })
	go func() {
		fmt.Printf("Echo auth example listening on http://localhost%s\n", address)
		if err := e.Start(address); err != nil && !errors.Is(err, http.ErrServerClosed) {
			fmt.Fprintln(os.Stderr, err)
		}
	}()
	if err := shutdown.Wait(); err != nil {
		fmt.Fprintln(os.Stderr, "graceful shutdown:", err)
	}
}

func runHTTPServer(name string, server *http.Server) {
	shutdown := graceful.NewShutdown(10 * time.Second)
	shutdown.Register(func(ctx context.Context) error { return server.Shutdown(ctx) })
	go func() {
		fmt.Printf("%s auth example listening on http://localhost%s\n", name, address)
		if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			fmt.Fprintln(os.Stderr, err)
		}
	}()
	if err := shutdown.Wait(); err != nil {
		fmt.Fprintln(os.Stderr, "graceful shutdown:", err)
	}
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
