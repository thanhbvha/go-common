package httpkit

import (
	"net"
	"net/http"
	"net/netip"
)

// ClientIP returns the direct peer IP from RemoteAddr. It intentionally does
// not trust forwarding headers because net/http has no built-in trusted-proxy
// configuration.
func ClientIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err == nil {
		return host
	}
	return r.RemoteAddr
}

// RateLimitKey returns the quota key for the direct peer; see NormalizeIPKey.
func RateLimitKey(r *http.Request) string { return NormalizeIPKey(ClientIP(r)) }

// NormalizeIPKey turns an IP string into a quota key: IPv4-mapped IPv6 is
// unmapped, zones are dropped, and IPv6 is bucketed by /64 (one customer
// network) so rotating addresses cannot evade a limit. Unparseable values
// (e.g. unix sockets, empty) are returned unchanged.
func NormalizeIPKey(raw string) string {
	addr, err := netip.ParseAddr(raw)
	if err != nil {
		return raw
	}
	addr = addr.WithZone("").Unmap()
	if addr.Is6() {
		return netip.PrefixFrom(addr, 64).Masked().String()
	}
	return addr.String()
}
