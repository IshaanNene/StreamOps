package runs

import (
	"crypto/tls"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/plain"
	"github.com/twmb/franz-go/pkg/sasl/scram"
)

// Security returns the options for a cluster that needs TLS or a login. The
// control plane has the same function, because it is a separate module.
func Security(useTLS bool, mechanism, user, password string) ([]kgo.Opt, error) {
	var opts []kgo.Opt
	if useTLS {
		opts = append(opts, kgo.DialTLSConfig(&tls.Config{MinVersion: tls.VersionTLS12}))
	}
	switch mechanism {
	case "":
	case "PLAIN":
		opts = append(opts, kgo.SASL(plain.Auth{User: user, Pass: password}.AsMechanism()))
	case "SCRAM-SHA-256":
		opts = append(opts, kgo.SASL(scram.Auth{User: user, Pass: password}.AsSha256Mechanism()))
	case "SCRAM-SHA-512":
		opts = append(opts, kgo.SASL(scram.Auth{User: user, Pass: password}.AsSha512Mechanism()))
	default:
		return nil, fmt.Errorf("STREAMOPS_KAFKA_SASL_MECHANISM %q is not supported; use PLAIN, SCRAM-SHA-256 or SCRAM-SHA-512", mechanism)
	}
	return opts, nil
}
