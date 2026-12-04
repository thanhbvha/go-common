package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/gofiber/fiber/v2"
	"github.com/labstack/echo/v4"
	"github.com/thanhbvha/go-common/v2/logger"
	echolog "github.com/thanhbvha/go-common/v2/logger/middleware/echo"
	fiberlog "github.com/thanhbvha/go-common/v2/logger/middleware/fiber"
	ginlog "github.com/thanhbvha/go-common/v2/logger/middleware/gin"
	nethttplog "github.com/thanhbvha/go-common/v2/logger/middleware/nethttp"
	"github.com/thanhbvha/go-common/v2/utils/ctxkey"
)

// Every example below runs by default. Nothing listens on a port and the file
// example writes to a temporary directory that is removed on exit.
func main() {
	fmt.Println("=== Logger Module Examples ===")

	runDefaultRuntimeExamples() // 1-3: sync logging, child loggers, request IDs
	runAsyncOverflowExample()   // 4: bounded async queue, OverflowDrop, OnError
	runFileRotationExample()    // 5: owned file writer and Shutdown
	runHTTPMiddlewareExample()  // 6: access-log middleware for net/http, Gin, Echo, Fiber
}

// shutdown drains accepted records and closes owned writers. Always bound it with
// a deadline and check the error; Close() hides it behind a fixed five seconds.
func shutdown(l *logger.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := l.Shutdown(ctx); err != nil {
		fmt.Println("shutdown error:", err)
	}
}

// =====================================================================
// 1-3. SYNCHRONOUS DEFAULT RUNTIME, CHILD LOGGERS, REQUEST IDS
// =====================================================================
func runDefaultRuntimeExamples() {
	// Synchronous is the default: a call returns after the record is written.
	opts := logger.DefaultOptions()
	opts.Level = slog.LevelDebug
	opts.TextFormat = true // readable locally; leave false for JSON in production
	l := logger.New(opts)

	// SetDefault is process bootstrap: it lets any package call logger.Info()
	// without passing the runtime around. Only this root runtime owns Shutdown.
	logger.SetDefault(l)
	defer logger.SetDefault(nil)
	defer shutdown(l)

	fmt.Println("\n--- 1. Synchronous logging ---")
	logger.Info("This is a synchronous INFO log", "module", "main")
	logger.Debug("This is a synchronous DEBUG log", "user_id", 123)
	logger.Error("Database query failed", "error", errors.New("simulated db timeout"), "query_id", "Q-1234")
	// The *Async functions are the same as Info/Error/Warn/Debug. Whether a record
	// is queued is decided by Options.Async (example 4), not by the method name.
	logger.InfoAsync("Same behaviour as Info on a synchronous runtime")

	fmt.Println("\n--- 2. Child logger (pre-attached fields) ---")
	// With returns a native *slog.Logger. It adds fields only and cannot close
	// the runtime, so it is safe to hand to workers.
	worker := logger.With("component", "background_worker", "worker_id", 42)
	worker.Info("Worker started")
	worker.Debug("Processing item", "item_id", "A1")
	worker.Warn("Item skipped", "item_id", "A2", "reason", "invalid_format")

	fmt.Println("\n--- 3. Context-aware logging (request ID) ---")
	// Middleware stores the validated request ID in the context via ctxkey.
	ctx := ctxkey.SetRequestID(context.Background(), "REQ-9999")
	logger.InfoWithContext(ctx, "Processing payment request", "amount", 500)
	logger.ErrorWithContext(ctx, "Payment failed", "reason", "insufficient_funds")
	// logger.ContextKeyRequestID is read when ctxkey has no ID.
	keyed := context.WithValue(context.Background(), logger.ContextKeyRequestID, "REQ-KEYED")
	logger.WarnWithContext(keyed, "Request ID taken from logger.ContextKeyRequestID")
	// No request ID in the context: the field is simply omitted.
	logger.InfoWithContext(context.Background(), "No request ID here")
}

// =====================================================================
// 4. ASYNC QUEUE, OVERFLOW POLICY AND OnError
// =====================================================================

// gatedWriter blocks every Write until release is closed, which fills the queue
// deterministically. Real writers (files, sockets) can stall the same way.
type gatedWriter struct {
	release chan struct{}
	mu      sync.Mutex
	written int
}

func (w *gatedWriter) Write(p []byte) (int, error) {
	<-w.release
	w.mu.Lock()
	w.written++
	w.mu.Unlock()
	return len(p), nil
}

func runAsyncOverflowExample() {
	fmt.Println("\n--- 4. Async queue with OverflowDrop ---")

	w := &gatedWriter{release: make(chan struct{})}
	var dropped atomic.Int64
	l := logger.New(logger.Options{
		Writer:     w,
		Async:      true, // opt in only after measuring your workload
		BufferSize: 2,    // bounded queue: memory use cannot grow without limit
		NumWorkers: 1,    // one worker keeps records in order
		// OverflowSync (the default) writes on the caller when the queue is full,
		// so nothing is lost but the caller can block. OverflowDrop never blocks
		// the caller and reports ErrDropped instead.
		Overflow: logger.OverflowDrop,
		// OnError must return promptly, be safe for concurrent use and must not
		// call Shutdown on the same runtime.
		OnError: func(err error) {
			if errors.Is(err, logger.ErrDropped) {
				dropped.Add(1)
			}
		},
	})

	const total = 10
	for i := range total {
		// Scalar attributes are safe: a queued record is read later by a worker, so
		// never pass a value you will mutate (slice, map, pointer) before it drains.
		l.Info("queued record", "seq", i)
	}

	close(w.release) // let the blocked writer finish
	shutdown(l)      // drains everything that was accepted

	w.mu.Lock()
	written := w.written
	w.mu.Unlock()
	fmt.Printf("logged=%d written=%d dropped=%d (written+dropped=%d)\n",
		total, written, dropped.Load(), int64(written)+dropped.Load())

	// After Shutdown the handler rejects new records with ErrClosed.
	rec := slog.NewRecord(time.Now(), slog.LevelInfo, "after shutdown", 0)
	err := l.Logger().Handler().Handle(context.Background(), rec)
	fmt.Println("after shutdown:", errors.Is(err, logger.ErrClosed))
}

// =====================================================================
// 5. FILE ROTATION (owned writer)
// =====================================================================
func runFileRotationExample() {
	fmt.Println("\n--- 5. File rotation ---")

	dir, err := os.MkdirTemp("", "logger-example-")
	if err != nil {
		fmt.Println("tempdir:", err)
		return
	}
	defer os.RemoveAll(dir)
	path := filepath.Join(dir, "app.log")

	l := logger.New(logger.Options{
		StdOut: false, // file only; with File unset and StdOut false, stdout is forced on
		File: &logger.FileOptions{
			Path:       path,
			MaxSizeMB:  10, // rotate at 10 MB (these are also the defaults)
			MaxBackups: 5,
			MaxAgeDays: 30,
			Compress:   true, // gzip rotated files
		},
	})
	l.Info("written to the rotating file", "path", "app.log")
	l.Warn("second record", "attempt", 2)

	// Shutdown closes the file this runtime opened. A Writer you pass in through
	// Options.Writer is borrowed and is never closed.
	shutdown(l)

	data, err := os.ReadFile(path)
	if err != nil {
		fmt.Println("read:", err)
		return
	}
	fmt.Printf("file contents:\n%s", data)
}

// =====================================================================
// 6. HTTP ACCESS-LOG MIDDLEWARE
// =====================================================================

// Each adapter has two middlewares. Register RequestIDMiddleware first: it
// validates X-Request-ID (at most 128 characters of letters, digits and . _ : -),
// replaces a bad one with a UUID and stores it. The access-log Middleware then
// logs that validated ID, and uses the raw header only if none was set.
//
// The middlewares log through the process default runtime (logger.SetDefault),
// so this example points the default at an in-memory buffer to show the output.
func runHTTPMiddlewareExample() {
	fmt.Println("\n--- 6. HTTP middleware (net/http, Gin, Echo, Fiber) ---")

	var buf bytes.Buffer
	l := logger.New(logger.Options{Writer: &buf}) // synchronous: written before the request returns
	logger.SetDefault(l)
	defer logger.SetDefault(nil)
	defer shutdown(l)

	badID := strings.Repeat("x", 129) // too long, so it must be replaced

	// net/http. The wrapper keeps Flush/Hijack working for streaming and WebSockets.
	nh := nethttplog.RequestIDMiddleware(nethttplog.Middleware(
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNotFound) })))
	rec := httptest.NewRecorder()
	nh.ServeHTTP(rec, newRequest(badID))
	report("net/http", rec.Header().Get("X-Request-ID"), &buf)

	// Gin.
	gin.SetMode(gin.TestMode)
	g := gin.New()
	g.Use(ginlog.RequestIDMiddleware(), ginlog.Middleware())
	g.GET("/missing", func(c *gin.Context) { c.Status(http.StatusNotFound) })
	rec = httptest.NewRecorder()
	g.ServeHTTP(rec, newRequest(badID))
	report("gin", rec.Header().Get("X-Request-ID"), &buf)

	// Echo. Echo runs its error handler after middleware, so the logged status for
	// a returned error comes from *echo.HTTPError (any other error is 500).
	e := echo.New()
	e.Use(echolog.RequestIDMiddleware(), echolog.Middleware())
	e.GET("/missing", func(echo.Context) error { return echo.NewHTTPError(http.StatusNotFound, "not found") })
	rec = httptest.NewRecorder()
	e.ServeHTTP(rec, newRequest(badID))
	report("echo", rec.Header().Get("X-Request-ID"), &buf)

	// Fiber. Same rule as Echo, with *fiber.Error.
	f := fiber.New()
	f.Use(fiberlog.RequestIDMiddleware(), fiberlog.Middleware())
	f.Get("/missing", func(*fiber.Ctx) error { return fiber.NewError(fiber.StatusNotFound, "not found") })
	resp, err := f.Test(newRequest(badID), -1)
	if err != nil {
		fmt.Println("fiber:", err)
		return
	}
	defer resp.Body.Close()
	report("fiber", resp.Header.Get("X-Request-ID"), &buf)
}

func newRequest(requestID string) *http.Request {
	req := httptest.NewRequest(http.MethodGet, "/missing", nil)
	req.Header.Set("X-Request-ID", requestID)
	return req
}

// report prints the access-log record written for the last request, then clears
// the buffer. The logged request_id must equal the ID returned to the client.
func report(name, responseID string, buf *bytes.Buffer) {
	var rec struct {
		Level string
		Msg   string
		Entry logger.LogEntry
	}
	if err := json.Unmarshal(buf.Bytes(), &rec); err != nil {
		fmt.Printf("%-9s no access log: %v\n", name, err)
		return
	}
	buf.Reset()
	fmt.Printf("%-9s level=%s status=%d path=%s request_id_matches_response=%t\n",
		name, rec.Level, rec.Entry.Status, rec.Entry.Path, rec.Entry.RequestID == responseID && responseID != "")
}
