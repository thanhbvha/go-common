package main

import (
	goErrors "errors"
	"fmt"
	"log"

	"github.com/thanhbvha/go-common/v2/xerrors"
)

func main() {
	fmt.Println("=== XErrors Module Examples ===")

	RunStandardErrorExample()
	RunWrappedErrorExample()
	RunErrorCheckingExample()
	RunErrorJoinExample()
	RunStackTraceAndFieldsExample()
}

// =====================================================================
// 1. Standard Predefined Error Handling
// =====================================================================
func RunStandardErrorExample() {
	fmt.Println("\n--- 1. Standard Error Handling ---")

	// Simulate an authentication failure. Predefined errors are shared values:
	// never modify them, and expect no useful stack (it was captured at init).
	// Use xerrors.New or xerrors.Wrap when the call site matters.
	err := xerrors.ErrUnauthorized

	logError(err)
}

// =====================================================================
// 2. Wrapping a System/3rd-party Error
// =====================================================================
func RunWrappedErrorExample() {
	fmt.Println("\n--- 2. Wrapped Error Handling ---")

	// Simulate an underlying driver error (e.g., from Postgres or Redis)
	dbErr := goErrors.New("connection reset by peer: timeout 30s")

	// Wrap system/third-party errors: the cause stays available for debugging, while
	// the API client receives only the safe "DB_CONNECTION_FAILED" response.
	err := xerrors.Wrap(dbErr, "DB_CONNECTION_FAILED", "Could not connect to the database", xerrors.StatusInternalServerError)

	logError(err)
}

// =====================================================================
// 3. Error Type Checking (Is / As)
// =====================================================================
func RunErrorCheckingExample() {
	fmt.Println("\n--- 3. Error Type Checking (Is / As) ---")

	// Wrap a driver error with the NOT_FOUND code.
	cause := goErrors.New("sql: no rows in result set")
	err := xerrors.Wrap(cause, "NOT_FOUND", "The user does not exist", xerrors.StatusNotFound)

	// Predefined errors match by Code, so this wrapped error matches ErrNotFound
	// even though it is a different value. The original cause stays reachable.
	fmt.Println("matches ErrNotFound:", xerrors.Is(err, xerrors.ErrNotFound))
	fmt.Println("matches the cause:  ", xerrors.Is(err, cause))
	fmt.Println("matches ErrConflict:", xerrors.Is(err, xerrors.ErrConflict))
}

// =====================================================================
// 4. Joining Multiple Errors (Go 1.20+)
// =====================================================================
func RunErrorJoinExample() {
	fmt.Println("\n--- 4. Joining Multiple Errors ---")

	// Simulate validating a form where multiple fields are invalid
	err1 := xerrors.New("INVALID_EMAIL", "The email format is incorrect", xerrors.StatusBadRequest)
	err2 := xerrors.New("PASSWORD_TOO_SHORT", "The password must be at least 8 characters", xerrors.StatusBadRequest)

	// Join them together!
	joinedErr := xerrors.Join(err1, err2)

	fmt.Printf("Joined Error Output:\n%v\n", joinedErr)
}

// logError is a helper to simulate how an HTTP framework (like Fiber or Gin)
// would handle and log the error.
func logError(err error) {
	// Extract the HTTP status code to send to the client (e.g. 401, 500)
	httpStatus := xerrors.HTTPStatusCode(err)

	// Extract the custom machine-readable code (e.g. "UNAUTHORIZED", "DB_CONNECTION_FAILED")
	code := xerrors.GetCode(err)

	fmt.Printf("HTTP Status sent to client: %d\n", httpStatus)
	fmt.Printf("Error Code sent to client: %s\n", code)

	// Print the full error (which includes the wrapped cause for our internal logs)
	log.Printf("Internal System Log: %v\n", err)
}

// =====================================================================
// 5. Stack Trace and Context Fields
// =====================================================================
func RunStackTraceAndFieldsExample() {
	fmt.Println("\n--- 5. Stack Trace and Context Fields ---")

	// Create an error with custom fields (e.g., user_id)
	err := xerrors.NewWithFields("USER_BLOCKED", "The user is temporarily blocked", 403, map[string]any{
		"user_id": 12345,
		"reason":  "multiple failed login attempts",
	})

	logError(err)

	// Extract fields
	fields := xerrors.GetFields(err)
	fmt.Printf("Extracted Fields: %+v\n", fields)

	// Extract and print stack trace
	stack := xerrors.StackTraceString(err)
	fmt.Printf("Stack Trace:%s\n", stack)

	// WrapWithFields keeps the cause and adds fields. Fields are for logs only;
	// the web error mapper never sends them to the client.
	wrapped := xerrors.WrapWithFields(goErrors.New("deadlock detected"), "ORDER_SAVE_FAILED",
		"Could not save the order", xerrors.StatusInternalServerError, map[string]any{"order_id": 42})
	logError(wrapped)
	fmt.Printf("Wrapped Fields: %+v\n", xerrors.GetFields(wrapped))
}
