package server

import (
	"strings"
	"testing"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
)

func TestMetricsLeaveOutUnknownThroughput(t *testing.T) {
	rate := float32(12.5)
	o := api.Overview{
		Services:   []api.ServiceHealth{{Name: api.Kafka, Status: api.Down}, {Name: api.Postgres, Status: api.Up}},
		Kafka:      &api.KafkaSummary{TotalLag: 17_000_000},
		Throughput: []api.ThroughputPoint{{EventsPerSecond: &rate}},
	}
	out := prometheus(o)
	for _, want := range []string{"streamops_service_up{service=\"kafka\"} 0\n", "streamops_service_up{service=\"postgres\"} 1\n",
		"streamops_kafka_consumer_lag 17000000\n", "streamops_kafka_events_per_second 12.5\n"} {
		if !strings.Contains(out, want) {
			t.Errorf("missing %q in:\n%s", want, out)
		}
	}
	o.Throughput = append(o.Throughput, api.ThroughputPoint{})
	if strings.Contains(prometheus(o), "events_per_second") {
		t.Error("an outage must not be reported as a rate")
	}
}
