package transport

import (
	"net"
	"strings"
)

// ConnectionValidator is implemented by transports that can inspect how they
// are connected to the broker. EventBus calls it once from Start when
// Config.Profile is "production" (a topology-level ProductionValidator would
// repeat the same finding per topology). Implementations must be pure.
type ConnectionValidator interface {
	ValidateConnection() []ProductionFinding
}

// ConnectionInfo is what a driver can tell about its broker connection.
type ConnectionInfo struct {
	// Addrs are the broker addresses ("host:port"). Empty means unknown, which
	// ConnectionFindings treats as remote.
	Addrs []string
	// Local marks a connection that cannot leave the host (a unix socket).
	Local bool
	// TLS is true when the connection is encrypted.
	TLS bool
	// TLSVerifyDisabled is true when TLS skips certificate verification.
	TLSVerifyDisabled bool
	// Authenticated is true when the client presents credentials (password,
	// SASL, or a client certificate).
	Authenticated bool
}

// IsLoopbackAddr reports whether a "host:port" (or bare host) is the local
// machine: an empty host, "localhost", or a loopback IP.
func IsLoopbackAddr(addr string) bool {
	host := addr
	if h, _, err := net.SplitHostPort(addr); err == nil {
		host = h
	}
	host = strings.Trim(host, "[]")
	if host == "" || strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// ConnectionFindings applies the production rules for one connection and
// namespaces every code with driver ("kafka.insecure_transport"):
//
//   - insecure_transport (error): unencrypted to a non-loopback address.
//   - tls_verify_disabled (error): TLS without certificate verification.
//   - no_auth (warning): no credentials to a non-loopback address.
//
// Messages never contain addresses or credentials.
func ConnectionFindings(driver string, c ConnectionInfo) []ProductionFinding {
	remote := !c.Local && !allLoopback(c.Addrs)
	var out []ProductionFinding
	if remote && !c.TLS {
		out = append(out, ProductionFinding{
			Code:    driver + ".insecure_transport",
			Message: "the connection is not encrypted and the broker is not on loopback (or its address is unknown); enable verified TLS",
		})
	}
	if c.TLS && c.TLSVerifyDisabled {
		out = append(out, ProductionFinding{
			Code:    driver + ".tls_verify_disabled",
			Message: "TLS certificate verification is disabled (InsecureSkipVerify); a man in the middle is not detected",
		})
	}
	if remote && !c.Authenticated {
		out = append(out, ProductionFinding{
			Code:    driver + ".no_auth",
			Message: "no credentials are configured for a non-loopback broker (password, SASL or a client certificate)",
			Warning: true,
		})
	}
	return out
}

// UnverifiedConnection is the finding for a client whose connection settings
// the driver cannot read.
func UnverifiedConnection(driver string) ProductionFinding {
	return ProductionFinding{
		Code:    driver + ".connection_unverified",
		Message: "the client type does not expose its connection settings, so TLS and authentication were not checked",
		Warning: true,
	}
}

func allLoopback(addrs []string) bool {
	if len(addrs) == 0 {
		return false
	}
	for _, a := range addrs {
		if !IsLoopbackAddr(a) {
			return false
		}
	}
	return true
}
