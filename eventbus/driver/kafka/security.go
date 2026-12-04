package kafka

import (
	"github.com/thanhbvha/go-common/v2/eventbus/transport"
	commonkafka "github.com/thanhbvha/go-common/v2/kafka"
)

var _ transport.ConnectionValidator = (*kafkaTransport)(nil)

// connectionInfo reads the encryption and credentials the driver's own client
// factory applies (see commonkafka.nativeConnectionOptions): TLS for SSL and
// SASLSSL, SASL for SASLPlaintext and SASLSSL.
func connectionInfo(cfg commonkafka.Config) *transport.ConnectionInfo {
	tls := cfg.SecurityProtocol == commonkafka.SSL || cfg.SecurityProtocol == commonkafka.SASLSSL
	// The factory rejects a SASL protocol without a mechanism, so the protocol
	// alone says whether SASL is in use.
	sasl := cfg.SecurityProtocol == commonkafka.SASLPlaintext || cfg.SecurityProtocol == commonkafka.SASLSSL
	info := &transport.ConnectionInfo{
		Addrs: cfg.Brokers, TLS: tls,
		// A client certificate counts as credentials when TLSConfig carries
		// Certificates; certificate callbacks are not inspected.
		Authenticated: sasl || (tls && cfg.TLSConfig != nil && len(cfg.TLSConfig.Certificates) > 0),
	}
	info.TLSVerifyDisabled = tls && cfg.TLSConfig != nil && cfg.TLSConfig.InsecureSkipVerify //nolint:gosec // reads the flag to report it
	if len(info.Addrs) == 0 {
		info.Addrs = []string{"localhost:9092"} // the factory's default
	}
	return info
}

// ValidateConnection reports plaintext or unverified connections to remote
// brokers, and the absence of credentials as a warning.
func (t *kafkaTransport) ValidateConnection() []transport.ProductionFinding {
	if t.conn == nil {
		return []transport.ProductionFinding{transport.UnverifiedConnection("kafka")}
	}
	return transport.ConnectionFindings("kafka", *t.conn)
}
