package health

import (
	"context"
	"fmt"
	"io"
	"net/http"
)

// httpCheckClient does not follow redirects: a 302 to a login page that
// answers 200 must not make a broken service look healthy. Per-request
// deadlines come from the probe context.
var httpCheckClient = &http.Client{
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
}

// HTTPChecker returns a CheckFunc that performs a GET to the given URL.
// expectedStatus is the HTTP status code considered healthy (e.g., 200).
// Redirects are not followed, so a 3xx status is compared as returned.
func HTTPChecker(url string, expectedStatus int) CheckFunc {
	return func(ctx context.Context) error {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		if err != nil {
			return err
		}
		resp, err := httpCheckClient.Do(req)
		if err != nil {
			return err
		}
		defer func() {
			// Drain a bounded amount so the keep-alive connection is reused
			// instead of paying a new TCP/TLS handshake on every probe.
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
			_ = resp.Body.Close()
		}()
		if resp.StatusCode != expectedStatus {
			return fmt.Errorf("unexpected status: got %d, want %d", resp.StatusCode, expectedStatus)
		}
		return nil
	}
}

// CustomChecker wraps any function as a CheckFunc for one-off checks.
func CustomChecker(fn func(ctx context.Context) error) CheckFunc {
	return fn
}
