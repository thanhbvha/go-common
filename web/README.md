# web

Core utilities for building REST APIs. Includes standardized responses for standard `net/http`, Fiber, Gin, and Echo, friendly validation, and framework middleware.

Standard `net/http` handlers can write the same response envelope without importing a web framework:

```go
import httpresp "github.com/thanhbvha/go-common/v2/web/response/nethttp"

func getUser(w http.ResponseWriter, r *http.Request) {
    user := User{ID: 1}
    if err := httpresp.Success(w, r, user); err != nil {
        // Log the encoding error; the response may already be committed.
    }
}
```

Standard-library middleware composes around an `http.Handler`:

```go
import (
    nethttplog "github.com/thanhbvha/go-common/v2/logger/middleware/nethttp"
    nethttpmw "github.com/thanhbvha/go-common/v2/web/middleware/nethttp"
)

mux := http.NewServeMux()
mux.Handle("/users", nethttpmw.ErrorHandler(func(w http.ResponseWriter, r *http.Request) error {
    return httpresp.Success(w, r, users)
}))

handler := nethttplog.RequestIDMiddleware(
    nethttplog.Middleware(
        nethttpmw.Recover(
            nethttpmw.Telemetry("HTTP Request")(mux),
        ),
    ),
)
```

Framework-specific adapters follow the same pattern. For example, with Fiber:

```go
import (
    "github.com/thanhbvha/go-common/v2/logger"
    fiberlog "github.com/thanhbvha/go-common/v2/logger/middleware/fiber"
    fibermw "github.com/thanhbvha/go-common/v2/web/middleware/fiber"
    fiberresp "github.com/thanhbvha/go-common/v2/web/response/fiber"
    "github.com/thanhbvha/go-common/v2/web/validator"
)

app := fiber.New(fiber.Config{
    // Formats xerrors and fiber errors into the standard JSON error response
    ErrorHandler: fibermw.ErrorHandler,
})

// Middlewares
app.Use(fibermw.Recover())
app.Use(fiberlog.RequestIDMiddleware())
app.Use(fiberlog.Middleware())
app.Use(fibermw.Telemetry("HTTP Request")) // Creates a span for each request

app.Post("/users", func(c *fiber.Ctx) error {
    var req UserReq
    c.BodyParser(&req)

    // Validate; each violation names the JSON field path, the rule and its param
    if errs, err := validator.Validate(&req); err != nil {
        return err
    } else if errs != nil {
        return fiberresp.ValidationError(c, errs)
    }

    return fiberresp.Success(c, req)
})
```

## Panic recovery

The standard `net/http`, Fiber, Gin, and Echo `Recover` middleware adapters use the shared
framework-independent `recovery` package. A recovered panic is logged with its
type, bounded message (`panic_message`, max 4 KiB), origin file/line/function, and
structured stack. Because the message reaches the log, never put secrets in a
panic value. Clients receive only a generic `INTERNAL_ERROR` response and the
current request ID; the panic message and stack are never sent to them.

Recovery applies only to the request goroutine. Application-created goroutines
must install their own `defer recovery.Catch(...)` boundary.

Two `net/http` behaviors differ from the framework adapters. `nethttpmw.Recover`
re-panics `http.ErrAbortHandler` without logging it, because `httputil.ReverseProxy`
uses it to abort a response on purpose. If a panic happens after the response
was already committed, a 500 can no longer be sent, so it logs the panic and then
panics with `http.ErrAbortHandler`. The server drops the connection and the
client sees a truncated body instead of one that looks complete. Run it under a
real `http.Server`, which handles that panic; a bare `httptest.ResponseRecorder`
call will see it.

## Middleware ordering

Use this outer-to-inner order for standard `net/http`; register middleware in
the equivalent request order for Fiber, Gin, and Echo:

1. Request ID
2. Access logger
3. Recovery
4. HTTP telemetry
5. Optional pre-auth direct-peer IP rate limit
6. Authentication
7. Optional authenticated user/API-key rate limit
8. Router or application handler

The logger remains outside recovery so it observes the recovered HTTP 500. A
user-keyed limiter must run after authentication. Forwarded client IP headers
must only be used after the application configures a trusted-proxy boundary.

## Response shapes

Every error response, whether it comes from an error handler or from a
`ginresp`/`fiberresp`/`echoresp`/`nethttp` `Error(...)` helper, uses the same
`response.ErrorResponse` envelope:

```json
{ "code": 404, "status": "NOT_FOUND", "message": "user does not exist", "request_id": "..." }
```

`status` is the `xerrors` code for errors passed through an error handler. For the
`Error(statusCode, message)` helpers it is derived from the HTTP status text
(`401` is `UNAUTHORIZED`, `429` is `TOO_MANY_REQUESTS`, `500` is `INTERNAL_ERROR`;
an unnamed status is `ERROR`). `request_id` is always present.

Success, created and validation responses use `response.Response`
(`code`, `message`, `data` or `errors`, `request_id`). `NewPaginated` adds
`total_rows`, `total_pages`, `page` and `size`.

## Error handlers

`ErrorHandler` exists for net/http (`nethttpmw.ErrorHandler`, which wraps a
handler that returns `error`), Fiber, Gin and Echo. Each one:

- maps the error through `response.FromError`, or the framework's own HTTP error
  (`fiber.Error`, `echo.HTTPError`) found with `errors.As`, so an error wrapped with
  `fmt.Errorf("...: %w", err)` keeps its status;
- logs the real error (code, cause and stack) when the status is 5xx, because the
  client only sees a masked message. Statuses below 500 are not logged. Keep
  credentials and personal data out of returned errors;
- leaves a response that was already written untouched (net/http, Gin, Echo).

## Telemetry errors

When a handler returns an error, the span is marked failed with the fixed text
`HTTP request failed`. If it is an `xerrors` error, the span also gets the
attribute `error.code` (for example `DB_DOWN`). The message and cause are never
exported.

## v2 contracts

`response.FromError` exposes only the explicit `xerrors.CustomError.Message` for
4xx errors. Wrapped causes, unknown errors, every 5xx and invalid HTTP statuses
are masked. Error response adapters normalize invalid error statuses to 500.

HTTP telemetry uses route templates where available and a fixed operation name
otherwise. It does not export URL paths, query strings, client IPs or raw errors.
For net/http templates, use Go ServeMux request patterns; unmatched routes keep
the fixed name. Applications control additional telemetry attributes explicitly.

Validation uses `validator.Validate(value)` or an immutable instance from
`validator.New(rules)`. Both return `(violations, error)`: nil/scalar inputs and
invalid schema tags return an error instead of panic. Rules are supplied during
construction and must be concurrency-safe. Violations report the JSON path of
the field (`items[1].name`) and the rule `param` (the `5` in `min=5`), never the
submitted value. There is no mutable global rule registry or unchecked `Struct` API.

Each violation serializes as:

```json
{ "field": "items[1].name", "tag": "min", "param": "5", "message": "Field items[1].name failed min validation" }
```

Messages are English and fixed-format. Translate them in the application if you
need another language.
