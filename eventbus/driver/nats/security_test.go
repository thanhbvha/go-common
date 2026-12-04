package nats

import (
	"testing"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
)

func TestValidateConnectionNATSIsAnHonestWarning(t *testing.T) {
	got := (&natsTransport{}).ValidateConnection()
	if len(got) != 1 || got[0].Code != "nats.connection_unverified" || !got[0].Warning {
		t.Fatalf("findings = %v", got)
	}
	var _ transport.ConnectionValidator = (*natsTransport)(nil)
}
