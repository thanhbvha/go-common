package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"github.com/thanhbvha/go-common/v2/foundation"
	foundationhttp "github.com/thanhbvha/go-common/v2/foundation/adapter/nethttp"
	"github.com/thanhbvha/go-common/v2/health"
	nethttphealth "github.com/thanhbvha/go-common/v2/health/handler/nethttp"
)

const secretDSN = "postgres://user:secret@internal-db/service: connection refused"

// addDiagnosticChecks registers a failing check whose error holds a secret and a
// check that panics with a secret, to show what each endpoint may reveal.
func addDiagnosticChecks(c *health.Checker) *health.Checker {
	c.AddReadinessCheck("database", func(context.Context) error { return errors.New(secretDSN) })
	c.AddReadinessCheck("cache", func(context.Context) error { panic("redis-password") })
	c.AddLivenessCheck("memory", func(context.Context) error { return nil })
	return c
}

// newDiagnostics returns the public probe handler (raw errors hidden, safe for
// load balancers and Kubernetes) and the admin handler (raw errors included, for
// operators only). Panic values are never exposed on either.
func newDiagnostics() (public, admin http.Handler) {
	publicChecker := addDiagnosticChecks(health.New().WithVersion("v1.2.0"))
	adminChecker := addDiagnosticChecks(health.New().WithVersion("v1.2.0").WithErrorDetails(true))

	pub := http.NewServeMux()
	pub.Handle("GET /health", nethttphealth.Handler(publicChecker))
	pub.Handle("GET /ready", nethttphealth.ReadyHandler(publicChecker))
	pub.Handle("GET /live", nethttphealth.LiveHandler(publicChecker))
	// A custom adapter: HTTPStatus keeps the status mapping identical to the built-in ones.
	pub.HandleFunc("GET /ping", func(w http.ResponseWriter, r *http.Request) {
		result := publicChecker.CheckLiveness(r.Context())
		w.WriteHeader(result.HTTPStatus())
		_, _ = fmt.Fprintln(w, result.Status)
	})

	adm := http.NewServeMux()
	adm.Handle("GET /health", nethttphealth.Handler(adminChecker))
	adm.Handle("GET /ready", nethttphealth.ReadyHandler(adminChecker))
	return pub, adm
}

func requireLoopback(addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("invalid admin address %q: %w", addr, err)
	}
	if ip := net.ParseIP(host); host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return fmt.Errorf("admin address %q must be loopback: error details must not be public", addr)
	}
	return nil
}

func runDiagnostics(ctx context.Context, addr, adminAddr string) error {
	if err := requireLoopback(adminAddr); err != nil {
		return err
	}
	public, admin := newDiagnostics()
	app, err := foundation.New(foundation.Config{
		Name: "health-diagnostics", StartupTimeout: 10 * time.Second, ShutdownTimeout: 10 * time.Second,
	})
	if err != nil {
		return err
	}
	for name, server := range map[string]*http.Server{
		"public": {Addr: addr, Handler: public, ReadHeaderTimeout: 5 * time.Second},
		"admin":  {Addr: adminAddr, Handler: admin, ReadHeaderTimeout: 5 * time.Second},
	} {
		if err := app.Register(foundationhttp.Component(name, server)); err != nil {
			return err
		}
	}
	fmt.Printf("public (errors hidden) http://%s, admin (errors shown) http://%s\n", addr, adminAddr)
	return app.Run(ctx)
}
