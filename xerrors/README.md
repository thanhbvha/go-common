# xerrors

A structured error handling package that wraps standard Go errors with business-level contexts, such as String Codes (e.g., `UNAUTHORIZED`) and HTTP Status Codes. This makes it trivial to map backend errors directly to REST API responses.

### Key Features
- **Structured Errors:** Every error carries a `Code`, `Message`, and `HTTPStatus`.
- **Error Wrapping:** Chain errors together using `xerrors.Wrap` while preserving the root cause.
- **Structured Fields:** Attach context such as `{"user_id": "7"}` with `NewWithFields` and `WrapWithFields`.
- **Stack Traces:** `New`, `NewWithFields`, `Wrap` and `WrapWithFields` capture up to 32 frames.
- **Pre-defined Common Errors:** Ready-to-use variables like `ErrNotFound`, `ErrUnauthorized`, and `ErrInternal`.
- **Match by Code:** `errors.Is(err, xerrors.ErrNotFound)` is true for any `CustomError` with code `NOT_FOUND`, including wrapped ones.
- **Standard Library Compatibility:** Proxies standard `errors.Is`, `errors.As`, and `errors.Join` for convenience.

### Quick Start

#### 1. Using Pre-defined Errors

The package comes with many standard HTTP errors out of the box.

```go
import "github.com/thanhbvha/go-common/v2/xerrors"

func GetUser(id string) (*User, error) {
    if id == "" {
        return nil, xerrors.ErrBadRequest
    }
    
    user, err := db.Find(id)
    if err != nil {
        if db.IsNotFound(err) {
            // Returns a 404 NOT_FOUND error
            return nil, xerrors.ErrNotFound 
        }
        return nil, xerrors.ErrInternal
    }
    return user, nil
}
```

These variables are shared sentinels. Do not modify their fields. Their stack was
captured when the package initialized, so it does not show where you returned
them. When you need a useful stack, return `xerrors.New(...)` or
`xerrors.Wrap(err, ...)` instead. Check for them with `errors.Is`, which compares
the `Code`:

```go
wrapped := xerrors.Wrap(sql.ErrNoRows, "NOT_FOUND", "user missing", 404)
errors.Is(wrapped, xerrors.ErrNotFound) // true: same code
errors.Is(wrapped, sql.ErrNoRows)       // true: the cause is kept
```

#### 2. Creating Custom Errors

You can define your own domain-specific errors.

```go
var ErrInsufficientFunds = xerrors.New("INSUFFICIENT_FUNDS", "You do not have enough balance", 400)
var ErrAccountLocked = xerrors.New("ACCOUNT_LOCKED", "Your account has been temporarily locked", 403)

func Withdraw(amount int) error {
    return ErrInsufficientFunds
}
```

#### 3. Wrapping Existing Errors

If a lower-level component fails (like a database or network call), wrap it to add HTTP context without losing the original stack/cause.

```go
func QueryData() error {
    err := db.Query(...)
    if err != nil {
        return xerrors.Wrap(err, "DB_QUERY_FAILED", "Failed to retrieve data from database", 500)
    }
    return nil
}
```

#### 4. Mapping a Safe Public Response

Do not serialize `err.Error()`: wrapped causes are diagnostic. Use the shared
response mapper so unknown errors, invalid statuses and all 5xx messages are
masked consistently.

```go
func ErrorMiddleware(c *fiber.Ctx, err error) error {
    requestID, _ := c.Locals("request_id").(string)
    public := response.FromError(err, requestID)
    return c.Status(public.Code).JSON(public)
}
```

#### 5. Adding Context Fields

```go
return xerrors.WrapWithFields(err, "USER_LOAD_FAILED", "Could not load user", 500,
    map[string]any{"user_id": id})
```

Fields are for logs and diagnostics. The web mapper never sends them to clients.
The web error handlers log the code, cause and stack (`StackTraceString`) when
the status is 5xx; read the fields yourself with `GetFields` if you want them in
your own log record.

### Key Types & Functions

| Symbol | Description |
|---|---|
| `CustomError` | The underlying struct implementing the `error` interface. `Is` matches by `Code`. |
| `New(code, msg, status)` | Create a new structured error. |
| `NewWithFields(code, msg, status, fields)` | Create a structured error with context fields. |
| `Wrap(err, code, msg, status)` | Wrap an existing error with structured context. Returns nil for a nil error. |
| `WrapWithFields(err, code, msg, status, fields)` | `Wrap` with context fields. Returns nil for a nil error. |
| `StackTraceString(err)` | Formats the captured stack as multi-line text, or "" if none. |
| `GetFields(err)` | Returns the context fields, or nil. |
| `HTTPStatusCode(err)` | Safely extracts the `HTTPStatus` from an error (returns 500 if unknown). |
| `GetCode(err)` | Safely extracts the `Code` from an error (returns "INTERNAL_ERROR" if unknown). |
| `Is(err, target)` | Proxy for standard `errors.Is`. |
| `As(err, target)` | Proxy for standard `errors.As`. |
| `Join(errs...)` | Proxy for standard `errors.Join`. |

## Public transport policy

`Error()` remains diagnostic and includes the cause; do not send it to clients.
The web error mapper publishes only `CustomError.Message` for valid 4xx errors,
masking causes and all 5xx/unknown errors. `HTTPStatusCode` normalizes invalid
statuses on non-nil errors to 500. Keep public messages free of credentials and
personal data; retain diagnostic context in the cause and structured fields.

Because 5xx messages are masked for clients, the web error handlers log the real
error server-side (see the [web README](../web/README.md#error-handlers)).
