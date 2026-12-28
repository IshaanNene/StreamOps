package config

import (
	"os"
	"slices"
	"strings"
	"testing"
)

func clear(t *testing.T) {
	t.Helper()
	for _, kv := range os.Environ() {
		if k, _, _ := strings.Cut(kv, "="); strings.HasPrefix(k, "STREAMOPS_") {
			t.Setenv(k, "")
		}
	}
}

func TestDefaultsAreSafe(t *testing.T) {
	clear(t)
	c := FromEnv()
	if c.Assistant.Provider != "ollama" || c.Assistant.APIKey != "" || c.Assistant.ShareMessages != "" {
		t.Errorf("assistant = %+v", c.Assistant)
	}
	if c.KafkaTLS || c.KafkaSASL != "" || !slices.Equal(c.KafkaBrokers, []string{"localhost:29092"}) {
		t.Errorf("kafka = %+v", c)
	}
	if slices.Contains(c.AllowedHosts, "*") || !slices.Contains(c.AllowedHosts, "localhost") {
		t.Errorf("allowed hosts = %v", c.AllowedHosts)
	}
}

func TestSettings(t *testing.T) {
	clear(t)
	t.Setenv("STREAMOPS_KAFKA_BROKERS", "a:1,b:2")
	t.Setenv("STREAMOPS_KAFKA_TLS", "true")
	t.Setenv("STREAMOPS_ALLOWED_HOSTS", "ops.example")
	c := FromEnv()
	if !c.KafkaTLS || !slices.Equal(c.KafkaBrokers, []string{"a:1", "b:2"}) || !slices.Equal(c.AllowedHosts, []string{"ops.example"}) {
		t.Errorf("config = %+v", c)
	}
	// Compose passes unset settings as empty strings, which must mean "default".
	t.Setenv("STREAMOPS_KAFKA_BROKERS", "")
	if got := FromEnv().KafkaBrokers; !slices.Equal(got, []string{"localhost:29092"}) {
		t.Errorf("brokers = %v", got)
	}
}
