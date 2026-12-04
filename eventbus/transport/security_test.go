package transport

import (
	"strings"
	"testing"
)

func TestIsLoopbackAddr(t *testing.T) {
	for addr, want := range map[string]bool{
		"localhost:6379": true, "LOCALHOST": true, "127.0.0.1:9092": true, "127.9.9.9:1": true,
		"[::1]:4222": true, "::1": true, ":6379": true, "": true,
		"10.0.0.5:6379": false, "redis.internal:6379": false, "[2001:db8::1]:1": false,
		"0.0.0.0:6379": false, "localhost.evil.com:1": false,
	} {
		if got := IsLoopbackAddr(addr); got != want {
			t.Errorf("IsLoopbackAddr(%q) = %v, want %v", addr, got, want)
		}
	}
}

func TestConnectionFindings(t *testing.T) {
	remote := []string{"broker.internal:9092"}
	for _, tt := range []struct {
		name string
		info ConnectionInfo
		want map[string]bool // code -> warning
	}{
		{"loopback plaintext is fine", ConnectionInfo{Addrs: []string{"127.0.0.1:1"}}, nil},
		{"unix socket is fine", ConnectionInfo{Addrs: remote, Local: true}, nil},
		{"remote plaintext, no auth", ConnectionInfo{Addrs: remote},
			map[string]bool{"x.insecure_transport": false, "x.no_auth": true}},
		{"remote plaintext, authenticated", ConnectionInfo{Addrs: remote, Authenticated: true},
			map[string]bool{"x.insecure_transport": false}},
		{"remote TLS, no auth", ConnectionInfo{Addrs: remote, TLS: true},
			map[string]bool{"x.no_auth": true}},
		{"remote TLS and auth", ConnectionInfo{Addrs: remote, TLS: true, Authenticated: true}, nil},
		{"TLS without verification", ConnectionInfo{Addrs: remote, TLS: true, TLSVerifyDisabled: true, Authenticated: true},
			map[string]bool{"x.tls_verify_disabled": false}},
		{"verify flag without TLS is ignored on loopback", ConnectionInfo{Addrs: []string{"localhost:1"}, TLSVerifyDisabled: true}, nil},
		{"unknown address is remote", ConnectionInfo{},
			map[string]bool{"x.insecure_transport": false, "x.no_auth": true}},
		{"one remote among loopback", ConnectionInfo{Addrs: []string{"localhost:1", "10.0.0.1:1"}, Authenticated: true},
			map[string]bool{"x.insecure_transport": false}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := map[string]bool{}
			for _, f := range ConnectionFindings("x", tt.info) {
				got[f.Code] = f.Warning
				if strings.ContainsAny(f.Message, "0123456789") && strings.Contains(f.Message, ":") {
					t.Errorf("message may leak an address: %q", f.Message)
				}
			}
			if len(got) != len(tt.want) {
				t.Fatalf("findings = %v, want %v", got, tt.want)
			}
			for code, warn := range tt.want {
				if w, ok := got[code]; !ok || w != warn {
					t.Fatalf("findings = %v, want %v", got, tt.want)
				}
			}
		})
	}
}
