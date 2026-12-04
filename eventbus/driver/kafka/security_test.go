package kafka

import (
	"crypto/tls"
	"testing"

	"github.com/thanhbvha/go-common/v2/eventbus/transport"
	commonkafka "github.com/thanhbvha/go-common/v2/kafka"
)

func kafkaConnCodes(t *testing.T, cfg commonkafka.Config) map[string]bool {
	t.Helper()
	tr, err := NewWithConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = tr.Close(t.Context()) })
	m := map[string]bool{} // code -> warning
	for _, f := range tr.(transport.ConnectionValidator).ValidateConnection() {
		m[f.Code] = f.Warning
	}
	return m
}

func TestValidateConnectionKafka(t *testing.T) {
	remote := []string{"kafka-1.internal:9092", "kafka-2.internal:9092"}
	cfg := func(mutate func(*commonkafka.Config)) commonkafka.Config {
		c := commonkafka.DefaultConfig()
		c.Brokers = remote
		mutate(&c)
		return c
	}
	sasl := func(c *commonkafka.Config) {
		c.SASLMechanism = commonkafka.SASLSCRAMSHA256
		c.SASLUsername, c.SASLPassword = "app", "synthetic"
	}
	for _, tt := range []struct {
		name string
		cfg  commonkafka.Config
		want map[string]bool
	}{
		{"default localhost", commonkafka.DefaultConfig(), nil},
		{"remote plaintext", cfg(func(*commonkafka.Config) {}),
			map[string]bool{"kafka.insecure_transport": false, "kafka.no_auth": true}},
		{"remote SASL over plaintext", cfg(func(c *commonkafka.Config) { c.SecurityProtocol = commonkafka.SASLPlaintext; sasl(c) }),
			map[string]bool{"kafka.insecure_transport": false}},
		{"remote TLS only", cfg(func(c *commonkafka.Config) { c.SecurityProtocol = commonkafka.SSL }),
			map[string]bool{"kafka.no_auth": true}},
		{"remote SASL_SSL", cfg(func(c *commonkafka.Config) { c.SecurityProtocol = commonkafka.SASLSSL; sasl(c) }), nil},
		{"mTLS counts as auth", cfg(func(c *commonkafka.Config) {
			c.SecurityProtocol = commonkafka.SSL
			c.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{{}}}
		}), nil},
		{"TLS verification off", cfg(func(c *commonkafka.Config) {
			c.SecurityProtocol = commonkafka.SASLSSL
			sasl(c)
			c.TLSConfig = &tls.Config{InsecureSkipVerify: true}
		}), map[string]bool{"kafka.tls_verify_disabled": false}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got := kafkaConnCodes(t, tt.cfg)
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

// A transport built without a Config (tests, wrappers) is reported, not trusted.
func TestValidateConnectionKafkaUnknown(t *testing.T) {
	got := (&kafkaTransport{}).ValidateConnection()
	if len(got) != 1 || got[0].Code != "kafka.connection_unverified" || !got[0].Warning {
		t.Fatalf("findings = %v", got)
	}
}
