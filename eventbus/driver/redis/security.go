package redis

import (
	"crypto/tls"

	goredis "github.com/redis/go-redis/v9"
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

var _ transport.ConnectionValidator = (*redisTransport)(nil)

// connectionInfo reads the go-redis options behind rc. Single and Sentinel
// (failover) clients expose *Options, Cluster exposes *ClusterOptions; any
// other UniversalClient (for example a wrapper) is not inspectable.
func connectionInfo(rc goredis.UniversalClient) (transport.ConnectionInfo, bool) {
	switch c := rc.(type) {
	case interface{ Options() *goredis.Options }:
		o := c.Options()
		if o == nil {
			return transport.ConnectionInfo{}, false
		}
		// A Sentinel client reports Addr "FailoverClient", which is not a host,
		// so it is treated as remote; its data-node addresses are not exposed.
		return transport.ConnectionInfo{
			Addrs: []string{o.Addr}, Local: o.Network == "unix",
			TLS: o.TLSConfig != nil, TLSVerifyDisabled: skipsVerify(o.TLSConfig),
			Authenticated: o.Password != "" || o.CredentialsProvider != nil || o.CredentialsProviderContext != nil,
		}, true
	case interface {
		Options() *goredis.ClusterOptions
	}:
		o := c.Options()
		if o == nil {
			return transport.ConnectionInfo{}, false
		}
		return transport.ConnectionInfo{
			Addrs: o.Addrs, TLS: o.TLSConfig != nil, TLSVerifyDisabled: skipsVerify(o.TLSConfig),
			Authenticated: o.Password != "" || o.CredentialsProvider != nil || o.CredentialsProviderContext != nil,
		}, true
	}
	return transport.ConnectionInfo{}, false
}

func skipsVerify(c *tls.Config) bool {
	return c != nil && c.InsecureSkipVerify //nolint:gosec // reads the flag to report it
}

// ValidateConnection reports plaintext or unverified connections to remote
// Redis servers, and a missing password as a warning.
func (t *redisTransport) ValidateConnection() []transport.ProductionFinding {
	info, ok := connectionInfo(t.rc)
	if !ok {
		return []transport.ProductionFinding{transport.UnverifiedConnection("redis")}
	}
	return transport.ConnectionFindings("redis", info)
}
