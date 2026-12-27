package server

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
)

// metrics serves the overview in the Prometheus text format. Kafka values come
// from the last good sample, so alert on streamops_service_up as well.
func (s *Server) metrics(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write([]byte(prometheus(s.Monitor.Overview())))
}

func prometheus(o api.Overview) string {
	var b strings.Builder
	gauge := func(name, help string) { fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s gauge\n", name, help, name) }
	value := func(name, help string, v any) {
		gauge(name, help)
		fmt.Fprintf(&b, "%s %v\n", name, v)
	}
	gauge("streamops_service_up", "1 if the service answered its last check.")
	for _, h := range o.Services {
		up := 0
		if h.Status == api.Up {
			up = 1
		}
		fmt.Fprintf(&b, "streamops_service_up{service=%q} %d\n", h.Name, up)
	}
	if n := len(o.Throughput); n > 0 && o.Throughput[n-1].EventsPerSecond != nil {
		value("streamops_kafka_events_per_second", "Events written to all topics.", *o.Throughput[n-1].EventsPerSecond)
	}
	if k := o.Kafka; k != nil {
		value("streamops_kafka_consumer_lag", "Committed lag across all consumer groups.", k.TotalLag)
		value("streamops_kafka_messages_retained", "Messages held in all topics.", k.Messages)
		value("streamops_kafka_topics", "Topics, without internal ones.", k.Topics)
		value("streamops_kafka_partitions_under_replicated", "Partitions with fewer in-sync replicas than configured.", k.UnderReplicated)
		value("streamops_kafka_sample_timestamp_seconds", "When the Kafka values were read.", k.SampledAt.Unix())
	}
	return b.String()
}
