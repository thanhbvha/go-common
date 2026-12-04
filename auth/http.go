package auth

import (
	"errors"
	"net/http"
)

// HTTPStatus maps an authentication or session error to a status code and a
// message that is safe to show a client. Dependency failures (Redis down, key
// store unreachable) become 503 so clients retry instead of discarding their
// credentials; everything else is 401. Use it in login and refresh handlers as
// well as in middleware.
func HTTPStatus(err error) (int, string) {
	if errors.Is(err, ErrAuthBackendUnavailable) {
		return http.StatusServiceUnavailable, "Authentication service unavailable"
	}
	return http.StatusUnauthorized, "Invalid or expired token"
}
