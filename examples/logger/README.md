# Logger Module

## Overview
The `logger` module is a structured logging runtime based on the standard
`log/slog` package. It is synchronous by default, with optional bounded async
admission, Lumberjack file rotation, and HTTP middleware for standard
`net/http`, Fiber, Gin, and Echo.

## Key Features
- `logger.Info()`, `logger.Error()`, etc. for standard logging.
- `logger.InfoAsync()` and the other `*Async` methods follow the runtime's
  configured mode; they do not make a synchronous runtime non-blocking.
- Built-in JSON vs Text formatting.

## Run it
```bash
go run ./examples/logger
```
Everything runs by default; nothing listens on a port and the file example uses a
temporary directory that is removed on exit.

| Section | File | Shows |
|---|---|---|
| 1. Synchronous logging | `main.go` | `Info/Debug/Error`, and that `*Async` is the same as the plain method |
| 2. Child logger | `main.go` | `logger.With(...)`: fields only, no lifecycle ownership |
| 3. Request ID | `main.go` | `ctxkey` ID, the logger's own `ContextKeyRequestID`, and no ID |
| 4. Async queue | `main.go` | `Async`, `BufferSize`, `OverflowDrop`, `OnError`, `ErrDropped`, `ErrClosed` |
| 5. File rotation | `main.go` | `FileOptions`, and `Shutdown` closing the file the runtime owns |
| 6. HTTP middleware | `main.go` | `RequestIDMiddleware` + `Middleware` for net/http, Gin, Echo, Fiber |

Section 4 prints `written+dropped=logged`. The split between written and dropped varies
between runs (a worker may take one record before the writer blocks), but the sum does not.
Section 6 sends an invalid `X-Request-ID` and checks that the logged ID equals the one
returned to the client. Echo and Fiber log the status of a returned error from
`*echo.HTTPError` / `*fiber.Error` (any other error is 500).

## Best Practices
- **Initialization**: Create the runtime with `runtime := logger.New(logger.DefaultOptions())` and call `logger.SetDefault(runtime)` early in `main()` so that sub-packages can call `logger.Info()` without passing the logger around.
- **Context Logging**: Prefer `logger.InfoWithContext(ctx, "message", "key", "val")` inside request handlers. It appends the shared request ID when present; add trace identifiers explicitly when your application policy permits them.
- **Async mode**: Set `Options.Async=true`, select a bounded queue and choose the documented overflow policy explicitly. The default overflow policy writes synchronously when the queue is full.
- **Graceful Shutdown**: Register the root runtime's `Shutdown(ctx)` with the application lifecycle after producers. Child sloggers add fields only and do not own shutdown.
