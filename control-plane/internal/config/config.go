// Package config reads settings from the environment.
package config

import (
	"os"
	"strings"

	"github.com/IshaanNene/StreamOps/control-plane/internal/assistant"
)

type Config struct {
	Addr         string
	DatabaseURL  string
	KafkaBrokers []string
	KafkaTLS     bool
	KafkaSASL    string
	KafkaUser    string
	KafkaPass    string
	GeneratorURL string
	FlinkURL     string
	// SinkURL has no password. SinkPassFile names the file that holds it.
	SinkURL      string
	SinkPassFile string
	// AllowedHosts are the hostnames a request may be addressed to.
	AllowedHosts []string
	Assistant    assistant.Config
}

func FromEnv() Config {
	return Config{
		KafkaTLS:     get("STREAMOPS_KAFKA_TLS", "") == "true",
		KafkaSASL:    get("STREAMOPS_KAFKA_SASL_MECHANISM", ""),
		KafkaUser:    get("STREAMOPS_KAFKA_USERNAME", ""),
		KafkaPass:    get("STREAMOPS_KAFKA_PASSWORD", ""),
		Addr:         get("STREAMOPS_ADDR", ":8080"),
		DatabaseURL:  get("STREAMOPS_DATABASE_URL", "postgres://streamops:streamops@localhost:5432/streamops"),
		KafkaBrokers: strings.Split(get("STREAMOPS_KAFKA_BROKERS", "localhost:29092"), ","),
		GeneratorURL: get("STREAMOPS_GENERATOR_URL", "http://localhost:8090"),
		FlinkURL:     get("STREAMOPS_FLINK_URL", "http://localhost:8081"),
		SinkURL:      get("STREAMOPS_SINK_DATABASE_URL", "postgres://sink@localhost:5432/sink"),
		SinkPassFile: get("STREAMOPS_SINK_PASSWORD_FILE", ""),
		AllowedHosts: strings.Split(get("STREAMOPS_ALLOWED_HOSTS", "localhost,127.0.0.1,::1,control-plane"), ","),
		Assistant: assistant.Config{
			Provider:      get("STREAMOPS_LLM_PROVIDER", "ollama"),
			BaseURL:       get("STREAMOPS_LLM_BASE_URL", ""),
			Model:         get("STREAMOPS_LLM_MODEL", ""),
			APIKey:        get("STREAMOPS_LLM_API_KEY", ""),
			ShareMessages: get("STREAMOPS_LLM_SHARE_MESSAGES", ""),
			// Compose sets this, because localhost there is the container.
			OllamaURL: get("STREAMOPS_OLLAMA_URL", "http://localhost:11434/v1"),
		},
	}
}

func get(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
