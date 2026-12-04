package redis

import (
	"context"
	"crypto/tls"
	"strings"
	"testing"

	goredis "github.com/redis/go-redis/v9"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func connCodes(t *testing.T, rc goredis.UniversalClient) map[string]bool {
	t.Helper()
	m := map[string]bool{} // code -> warning
	for _, f := range New(rc).(transport.ConnectionValidator).ValidateConnection() {
		m[f.Code] = f.Warning
		if strings.Contains(f.Message, "secret") {
			t.Errorf("message leaks a credential: %q", f.Message)
		}
	}
	return m
}

func TestValidateConnectionRedis(t *testing.T) {
	good := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: "redis.internal"}
	for _, tt := range []struct {
		name string
		rc   goredis.UniversalClient
		want map[string]bool
	}{
		{"loopback plaintext", goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:6379"}), nil},
		{"unix socket", goredis.NewClient(&goredis.Options{Network: "unix", Addr: "/var/run/redis.sock"}), nil},
		{"remote plaintext", goredis.NewClient(&goredis.Options{Addr: "redis.internal:6379"}),
			map[string]bool{"redis.insecure_transport": false, "redis.no_auth": true}},
		{"remote plaintext with password", goredis.NewClient(&goredis.Options{Addr: "redis.internal:6379", Password: "secret"}),
			map[string]bool{"redis.insecure_transport": false}},
		{"remote TLS and password", goredis.NewClient(&goredis.Options{Addr: "redis.internal:6379", Password: "secret", TLSConfig: good}), nil},
		{"remote TLS without password", goredis.NewClient(&goredis.Options{Addr: "redis.internal:6379", TLSConfig: good}),
			map[string]bool{"redis.no_auth": true}},
		{"TLS verification off", goredis.NewClient(&goredis.Options{Addr: "redis.internal:6379", Password: "secret",
			TLSConfig: &tls.Config{InsecureSkipVerify: true}}), map[string]bool{"redis.tls_verify_disabled": false}},
		{"credentials provider counts as auth", goredis.NewClient(&goredis.Options{Addr: "redis.internal:6379", TLSConfig: good,
			CredentialsProvider: func() (string, string) { return "u", "p" }}), nil},
		{"cluster plaintext", goredis.NewClusterClient(&goredis.ClusterOptions{Addrs: []string{"a.internal:1", "b.internal:1"}, Password: "secret"}),
			map[string]bool{"redis.insecure_transport": false}},
		{"cluster loopback", goredis.NewClusterClient(&goredis.ClusterOptions{Addrs: []string{"127.0.0.1:7000", "localhost:7001"}}), nil},
		{"cluster credentials provider counts as auth", goredis.NewClusterClient(&goredis.ClusterOptions{Addrs: []string{"a.internal:1"}, TLSConfig: good,
			CredentialsProviderContext: func(context.Context) (string, string, error) { return "u", "p", nil }}), nil},
		{"cluster TLS verification off", goredis.NewClusterClient(&goredis.ClusterOptions{Addrs: []string{"a.internal:1"}, Password: "secret",
			TLSConfig: &tls.Config{InsecureSkipVerify: true}}), map[string]bool{"redis.tls_verify_disabled": false}},
		{"cluster TLS", goredis.NewClusterClient(&goredis.ClusterOptions{Addrs: []string{"a.internal:1"}, Password: "secret", TLSConfig: good}), nil},
		{"sentinel without TLS", goredis.NewFailoverClient(&goredis.FailoverOptions{MasterName: "m", SentinelAddrs: []string{"s:26379"}, Password: "secret"}),
			map[string]bool{"redis.insecure_transport": false}},
		{"universal single remote", goredis.NewUniversalClient(&goredis.UniversalOptions{Addrs: []string{"redis.internal:6379"}}),
			map[string]bool{"redis.insecure_transport": false, "redis.no_auth": true}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Cleanup(func() { _ = tt.rc.Close() })
			got := connCodes(t, tt.rc)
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

// A client whose options cannot be read is reported, never silently trusted.
type opaqueRedis struct{ goredis.UniversalClient }

func TestValidateConnectionRedisOpaqueClient(t *testing.T) {
	got := connCodes(t, opaqueRedis{})
	if len(got) != 1 || !got["redis.connection_unverified"] {
		t.Fatalf("findings = %v, want one redis.connection_unverified warning", got)
	}
}
