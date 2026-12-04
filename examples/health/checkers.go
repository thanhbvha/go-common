package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"slices"
	"time"

	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
	"github.com/thanhbvha/go-common/v2/health"
	redischecker "github.com/thanhbvha/go-common/v2/health/checker/redis"
	sqlchecker "github.com/thanhbvha/go-common/v2/health/checker/sql"
)

// fakePool satisfies sqlchecker.Pinger. A real *sql.DB (or gorm's db.DB()) works the same way.
type fakePool struct{ err error }

func (p fakePool) PingContext(context.Context) error { return p.err }

// startFakeService serves /ok (200), /redirect (302 to /ok) and /down (503) on loopback.
func startFakeService() (baseURL string, stop func(), err error) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", nil, err
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /ok", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("GET /redirect", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/ok", http.StatusFound)
	})
	mux.HandleFunc("GET /down", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) })
	server := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() { _ = server.Serve(listener) }()
	return "http://" + listener.Addr().String(), func() { _ = server.Close() }, nil
}

// runCheckers runs every built-in checker once, stops the embedded Redis, and runs
// them again so the change is visible. Raw errors are shown because the output is
// local; see -demo=diagnostics for the production-safe default.
func runCheckers(ctx context.Context, w io.Writer) (before, after health.HealthResponse, err error) {
	baseURL, stopService, err := startFakeService()
	if err != nil {
		return before, after, err
	}
	defer stopService()
	redisServer, err := miniredis.Run()
	if err != nil {
		return before, after, err
	}
	defer redisServer.Close()
	// MaxRetries -1 keeps the "Redis stopped" probe fast and deterministic.
	redisClient := goredis.NewClient(&goredis.Options{Addr: redisServer.Addr(), MaxRetries: -1})
	defer func() { _ = redisClient.Close() }()

	checker := health.New().WithVersion("demo").WithTimeout(500 * time.Millisecond).WithErrorDetails(true)
	checker.AddReadinessCheck("http-ok", health.HTTPChecker(baseURL+"/ok", http.StatusOK))
	checker.AddReadinessCheck("http-503-expected", health.HTTPChecker(baseURL+"/down", http.StatusServiceUnavailable))
	checker.AddReadinessCheck("http-503-unexpected", health.HTTPChecker(baseURL+"/down", http.StatusOK))
	// Redirects are not followed: a 302 is not "healthy" unless 302 is expected.
	checker.AddReadinessCheck("http-redirect", health.HTTPChecker(baseURL+"/redirect", http.StatusOK))
	checker.AddReadinessCheck("http-redirect-302", health.HTTPChecker(baseURL+"/redirect", http.StatusFound))
	checker.AddReadinessCheck("sql", sqlchecker.New(fakePool{}))
	checker.AddReadinessCheck("sql-down", sqlchecker.New(fakePool{err: errors.New("connection refused")}))
	checker.AddReadinessCheck("redis", redischecker.New(redisClient))
	checker.AddReadinessCheck("custom", health.CustomChecker(func(context.Context) error { return nil }))
	// Honors the context, so the 500ms check timeout turns it into "down".
	checker.AddReadinessCheck("slow", health.CustomChecker(func(ctx context.Context) error { return sleep(ctx, 5*time.Second) }))

	before = checker.CheckReadiness(ctx)
	printResponse(w, "first probe (Redis up)", before)
	redisServer.Close()
	after = checker.CheckReadiness(ctx)
	printResponse(w, "after stopping Redis", after)
	return before, after, nil
}

func printResponse(w io.Writer, title string, r health.HealthResponse) {
	_, _ = fmt.Fprintf(w, "%s: %s (HTTP %d)\n", title, r.Status, r.HTTPStatus())
	for _, name := range slices.Sorted(maps.Keys(r.Checks)) {
		c := r.Checks[name]
		_, _ = fmt.Fprintf(w, "  %-20s %-4s %s\n", name, c.Status, c.Error)
	}
}
