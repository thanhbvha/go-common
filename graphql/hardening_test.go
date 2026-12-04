package graphql

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	gql "github.com/99designs/gqlgen/graphql"
	"github.com/thanhbvha/go-common/v2/logger"
	"github.com/thanhbvha/go-common/v2/xerrors"
)

// A client that stalls mid-body must get 408 and free its admission slot even
// though the http.Server has no ReadTimeout.
func TestSlowBodyReleasesSlot(t *testing.T) {
	s := newTestServer(t, Config{MaxConcurrentRequests: 1, RequestTimeout: 200 * time.Millisecond}, nil)
	ts := httptest.NewServer(s)
	defer ts.Close()

	conn, err := net.Dial("tcp", ts.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_, _ = conn.Write([]byte("POST /query HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\nContent-Length: 100\r\n\r\n{\"query\""))
	_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
	res, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("slow body was never cut off: %v", err)
	}
	if res.StatusCode != 408 {
		t.Fatalf("got %d, want 408", res.StatusCode)
	}

	// The only slot must be free again.
	if w := query(s, "{value}"); w.Code != 200 {
		t.Fatalf("slot not released: %d %s", w.Code, w.Body)
	}
}

func TestLoaderErrorsArePublic4xx(t *testing.T) {
	for _, tc := range []struct {
		err  error
		code string
	}{
		{ErrNotFound, "NOT_FOUND"},
		{ErrLoaderLimit, "LOADER_LIMIT_EXCEEDED"},
		{xerrors.Wrap(ErrNotFound, "NOT_FOUND", "wrapped", 404), "NOT_FOUND"},
	} {
		s := newTestServer(t, Config{}, func(ctx context.Context) *gql.Response {
			gql.AddError(ctx, tc.err)
			return &gql.Response{Data: json.RawMessage(`{"value":null}`)}
		})
		if got := errorCode(t, query(s, "{value}")); got != tc.code {
			t.Fatalf("got %q, want %q", got, tc.code)
		}
	}
	if !errors.Is(xerrors.New("NOT_FOUND", "other", 404), ErrNotFound) {
		t.Fatal("ErrNotFound must still match by code")
	}
}

func TestMaskedErrorIsLoggedWithoutDetails(t *testing.T) {
	var buf bytes.Buffer
	logger.SetDefault(logger.New(logger.Options{Writer: &buf}))
	defer logger.SetDefault(nil)

	for _, err := range []error{errors.New("secret-dsn"), xerrors.New("DB_DOWN", "secret-dsn", 500)} {
		buf.Reset()
		s := newTestServer(t, Config{}, func(ctx context.Context) *gql.Response {
			gql.AddError(ctx, err)
			return &gql.Response{Data: json.RawMessage(`{"value":null}`)}
		})
		w := query(s, "{value}")
		out := buf.String()
		if !strings.Contains(out, "GraphQL internal error masked") || !strings.Contains(out, "error_type") {
			t.Fatalf("masked error not logged: %q", out)
		}
		if strings.Contains(out, "secret-dsn") || strings.Contains(w.Body.String(), "secret-dsn") {
			t.Fatalf("error text leaked: log=%q body=%s", out, w.Body)
		}
		if _, ok := err.(*xerrors.CustomError); ok && !strings.Contains(out, "DB_DOWN") {
			t.Fatalf("xerrors code missing: %q", out)
		}
	}

	// Public 4xx errors are expected traffic and must not be logged as errors.
	buf.Reset()
	s := newTestServer(t, Config{}, func(ctx context.Context) *gql.Response {
		gql.AddError(ctx, xerrors.New("DENIED", "Access denied", 403))
		return &gql.Response{Data: json.RawMessage(`{"value":null}`)}
	})
	query(s, "{value}")
	if buf.Len() != 0 {
		t.Fatalf("4xx was logged: %q", buf.String())
	}
}
