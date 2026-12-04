package nats

import "github.com/thanhbvha/go-common/v2/eventbus/transport"

var _ transport.ConnectionValidator = (*natsTransport)(nil)

// ValidateConnection can only warn: the transport is built from a
// JetStreamContext, which does not expose the connection's URLs, TLS settings
// or credentials. Check them where the connection is created (nats.Config:
// use tls:// URLs plus CredFile or NKeyFile). A caller who wants this checked
// can accept the warning with Config.ProfileExceptions.
func (t *natsTransport) ValidateConnection() []transport.ProductionFinding {
	return []transport.ProductionFinding{transport.UnverifiedConnection("nats")}
}
