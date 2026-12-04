package interceptors

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/thanhbvha/go-common/v2/logger"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestLogLevels(t *testing.T) {
	var buf bytes.Buffer
	previous := logger.Default()
	logger.SetDefault(logger.New(logger.Options{Writer: &buf, Level: slog.LevelDebug, TextFormat: true}))
	t.Cleanup(func() { logger.SetDefault(previous) })

	for _, tc := range []struct {
		method string
		err    error
		level  string
	}{
		{"/app.Svc/Get", nil, "level=INFO"},
		{"/app.Svc/Get", status.Error(codes.NotFound, "x"), "level=WARN"},
		{"/app.Svc/Get", context.Canceled, "level=WARN"},
		{"/app.Svc/Get", errors.New("db down"), "level=ERROR"},
		{"/app.Svc/Get", status.Error(codes.Unavailable, "x"), "level=ERROR"},
		{"/grpc.health.v1.Health/Check", nil, "level=DEBUG"},
	} {
		buf.Reset()
		logRPC(context.Background(), tc.method, time.Now(), tc.err)
		if !strings.Contains(buf.String(), tc.level) {
			t.Errorf("%s %v: want %s, got %q", tc.method, tc.err, tc.level, buf.String())
		}
		if strings.Contains(buf.String(), "db down") {
			t.Error("raw error text logged")
		}
	}
}
