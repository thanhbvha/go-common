// Package authhttp contains framework-neutral HTTP authentication helpers used
// by the Fiber, Gin, Echo, and net/http middleware adapters.
package authhttp

import (
	"net/http"
	"strings"

	"github.com/thanhbvha/go-common/v2/auth"
)

// Challenge values for the WWW-Authenticate header (RFC 6750 section 3). A
// request with no credentials gets the bare scheme; a rejected token also names
// the error. 503 responses carry no challenge: the credential was not at fault.
const (
	ChallengeMissing = "Bearer"
	ChallengeInvalid = `Bearer error="invalid_token"`
)

// ForbiddenMessage is the generic 403 body: it never says which role was needed.
const ForbiddenMessage = "Forbidden"

// Authorize decides the status for an authorization check on the value an
// authentication middleware stored. It returns 0 when access is allowed.
// No stored value means authentication did not run or failed: 401 with a
// challenge. A value of the wrong type or one the policy rejects is 403, so a
// mis-wired route fails closed.
func Authorize[T any](stored any, found bool, allow func(T) bool) (status int, message, challenge string) {
	if !found || stored == nil {
		return http.StatusUnauthorized, "Missing or invalid Authorization header", ChallengeMissing
	}
	value, ok := stored.(T)
	if !ok || !allow(value) {
		return http.StatusForbidden, ForbiddenMessage, ""
	}
	return 0, "", ""
}

// BearerToken extracts a non-empty token from an Authorization header using
// the Bearer scheme. Scheme matching is case-insensitive.
func BearerToken(header string) string {
	parts := strings.Fields(header)
	if len(parts) != 2 || !strings.EqualFold(parts[0], "bearer") {
		return ""
	}
	return parts[1]
}

// Failure exposes only a generic status/message. Diagnostic causes stay in the
// validation error for application logging and errors.Is.
func Failure(err error) (int, string) {
	return auth.HTTPStatus(err)
}

// ChallengeFor returns the WWW-Authenticate value for a status, or "" if none.
func ChallengeFor(status int) string {
	if status == http.StatusUnauthorized {
		return ChallengeInvalid
	}
	return ""
}
