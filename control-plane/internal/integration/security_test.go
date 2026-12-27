//go:build integration

package integration

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/kafka"
)

func TestLogin(t *testing.T) {
	admin := kadm.NewClient(must[*kgo.Client](t)(kgo.NewClient(kgo.SeedBrokers(brokers))))
	defer admin.Close()
	for _, m := range []kadm.ScramMechanism{kadm.ScramSha256, kadm.ScramSha512} {
		res := must[kadm.AlteredUserSCRAMs](t)(admin.AlterUserSCRAMs(t.Context(), nil,
			[]kadm.UpsertSCRAM{{User: "test", Mechanism: m, Iterations: 4096, Password: "secret"}}))
		if err := res.Error(); err != nil {
			t.Fatal(err)
		}
	}
	for _, mechanism := range []string{"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"} {
		for _, password := range []string{"secret", "wrong"} {
			t.Run(mechanism+" "+password, func(t *testing.T) {
				security := must[[]kgo.Opt](t)(kafka.Security(false, mechanism, "test", password))
				c := must[*kafka.Client](t)(kafka.New([]string{env("TEST_KAFKA_LOGIN_BROKERS", "127.0.0.1:39093")}, security...))
				defer c.Close()
				_, err := c.Topics(t.Context())
				if password == "secret" {
					if err != nil {
						t.Error(err)
					}
					return
				}
				wantCode(t, err, apperr.CodeUnavailable)
				if err != nil && !strings.Contains(err.Error(), "STREAMOPS_KAFKA_PASSWORD") {
					t.Errorf("the error does not mention the login: %v", err)
				}
			})
		}
	}
	if _, err := kafka.Security(false, "GSSAPI", "", ""); err == nil {
		t.Error("an unsupported mechanism was accepted")
	}
}

func TestTLSChecksTheCertificate(t *testing.T) {
	untrusted := httptest.NewTLSServer(nil)
	defer untrusted.Close()
	security := must[[]kgo.Opt](t)(kafka.Security(true, "", "", ""))
	c := must[*kafka.Client](t)(kafka.New([]string{untrusted.Listener.Addr().String()}, security...))
	defer c.Close()
	if _, err := c.Ping(t.Context()); err == nil || !strings.Contains(err.Error(), "certificate") {
		t.Errorf("err = %v, want a certificate error", err)
	}
}
