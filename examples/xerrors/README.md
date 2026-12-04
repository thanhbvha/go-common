# XErrors Module

## Overview
The `xerrors` module provides a standardized error wrapping and categorization system. It bridges the gap between Go's standard `error` interface and structured HTTP APIs, allowing you to return rich error details to logs while exposing safe, sanitized status codes to clients.

## Key Features
- `xerrors.New(code, message, httpStatus)`: Creates a new business error with a captured stack trace.
- `xerrors.NewWithFields(code, message, httpStatus, fields)`: Creates a new error with structured context fields and a stack trace.
- `xerrors.Wrap(err, code, message, httpStatus)`: Wraps an existing (e.g., driver) error, keeping it as the cause and capturing a stack trace at the wrap site.
- `xerrors.WrapWithFields(err, code, message, httpStatus, fields)`: Wraps an error and attaches structured context fields.
- `xerrors.HTTPStatusCode(err)`: Automatically extracts the correct HTTP status code for Fiber/Gin responses.
- `xerrors.GetCode(err)`: Extracts the machine-readable error string (e.g., `USER_NOT_FOUND`).
- `xerrors.Is(err, target)`: Convenience wrapper for `errors.Is`. A `CustomError` matches a sentinel such as `ErrNotFound` by `Code`, so a wrapped error with the same code matches too.
- `xerrors.Join(errs...)`: Combines multiple errors into one (`errors.Join`).
- `xerrors.StackTraceString(err)`: Formats the captured stack trace into a readable string.
- `xerrors.GetFields(err)`: Extracts structured context fields from the error.

## Covered Examples
1. `RunStandardErrorExample()`: Demonstrates how to use and log predefined standard errors.
2. `RunWrappedErrorExample()`: Demonstrates how to wrap system/3rd-party errors to prevent sensitive data leaks.
3. `RunErrorCheckingExample()`: Demonstrates `xerrors.Is()`: a wrapped error matches a predefined error by code and still matches its original cause.
4. `RunErrorJoinExample()`: Demonstrates how to combine multiple errors together, for example to report several validation failures.
5. `RunStackTraceAndFieldsExample()`: Demonstrates how to attach structured context fields with `NewWithFields` and `WrapWithFields` and print the stack trace.

## Best Practices
- **Errors that reach a transport**: Use `xerrors.New` or `xerrors.Wrap` for errors that an HTTP/gRPC/GraphQL handler maps to a response, so they carry a code and status. Plain `errors.New`/`fmt.Errorf` remain fine for internal errors that are wrapped before they reach a handler.
- **System Errors**: When a database driver, Redis, or HTTP client returns an error, never return it directly to the user. Wrap it, for example `xerrors.Wrap(err, "SYSTEM_ERROR", "A secure message", 500)`, and map responses with `response.FromError`: 5xx messages and causes are masked for the client, while the server log keeps the cause. Keep credentials and personal data out of messages and fields.
