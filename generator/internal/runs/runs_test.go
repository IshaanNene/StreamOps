package runs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

func fake(t *testing.T) (*Manager, *kfake.Cluster) {
	t.Helper()
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(4, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	ctx, cancel := context.WithCancel(context.Background())
	m := NewManager(ctx, cluster.ListenAddrs())
	t.Cleanup(func() { cancel(); m.Wait() })
	return m, cluster
}

func start(t *testing.T, m *Manager, id string, seed int64, cfg Config) {
	t.Helper()
	cfg.Topic = "orders"
	if _, err := m.Start(id, seed, cfg); err != nil {
		t.Fatal(err)
	}
}

func wait(t *testing.T, m *Manager, id string, until func(Status) bool) Status {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		s, ok := m.Get(id)
		if !ok {
			t.Fatalf("run %s is unknown", id)
		}
		if until(s) {
			return s
		}
		if time.Now().After(deadline) {
			t.Fatalf("still %+v", s)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func ended(s Status) bool { return s.State != Running }

// read returns every message in the topic by event ID, and fails on a repeat.
func read(t *testing.T, cluster *kfake.Cluster) map[string]*kgo.Record {
	t.Helper()
	want := int64(0)
	for _, p := range cluster.PartitionInfos("orders") {
		want += p.HighWatermark
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.ConsumeTopics("orders"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	out := map[string]*kgo.Record{}
	for n := int64(0); n < want; {
		f := cl.PollFetches(ctx)
		if err := f.Err(); err != nil {
			t.Fatal(err)
		}
		f.EachRecord(func(r *kgo.Record) {
			n++
			id := header(r, "streamops-event-id")
			if id == "" || out[id] != nil {
				t.Fatalf("event ID %q is missing or repeated", id)
			}
			out[id] = r
		})
	}
	return out
}

func header(r *kgo.Record, key string) string {
	for _, h := range r.Headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}

func TestRunProducesExactlyWhatItReports(t *testing.T) {
	m, cluster := fake(t)
	start(t, m, "a", 7, Config{Count: 5000, RatePerSecond: 20_000, MalformedRatio: 0.1})
	s := wait(t, m, "a", ended)
	if s.State != Completed || s.Produced != 5000 {
		t.Fatalf("run = %+v", s)
	}
	events := read(t, cluster)
	broken := int64(0)
	for _, r := range events {
		defect := header(r, "streamops-gen-defect")
		if defect != "" {
			broken++
		}
		if (defect == "truncated_json") == json.Valid(r.Value) {
			t.Fatalf("defect %q does not match the value %s", defect, r.Value)
		}
		if parts := strings.Split(header(r, "traceparent"), "-"); len(parts) != 4 || len(parts[1]) != 32 || len(parts[2]) != 16 {
			t.Fatalf("traceparent = %v", parts)
		}
	}
	if len(events) != 5000 || broken != s.Malformed || broken == 0 {
		t.Errorf("%d events with %d broken; the run reported %+v", len(events), broken, s)
	}
}

func TestSameSeedSendsTheSameEvents(t *testing.T) {
	var ids [2]map[string]*kgo.Record
	for i := range ids {
		m, cluster := fake(t)
		start(t, m, "a", 42, Config{Count: 300, RatePerSecond: 20_000})
		wait(t, m, "a", ended)
		ids[i] = read(t, cluster)
	}
	for id := range ids[0] {
		if ids[1][id] == nil {
			t.Fatalf("event %s is only in the first run", id)
		}
	}
}

// The control plane repeats a start when it does not hear back.
func TestStartingTwiceRunsOnce(t *testing.T) {
	m, cluster := fake(t)
	for range 3 {
		start(t, m, "a", 1, Config{Count: 100, RatePerSecond: 20_000})
	}
	wait(t, m, "a", ended)
	if n := len(read(t, cluster)); n != 100 {
		t.Errorf("%d events, want 100", n)
	}
}

func TestStopReportsAFinalCount(t *testing.T) {
	m, cluster := fake(t)
	start(t, m, "a", 1, Config{Count: 1_000_000, RatePerSecond: 2000})
	wait(t, m, "a", func(s Status) bool { return s.Produced > 100 })
	s, known, err := m.Stop(t.Context(), "a")
	if err != nil || !known || s.State != Stopped {
		t.Fatalf("stop = %+v %v %v", s, known, err)
	}
	if n := len(read(t, cluster)); int64(n) != s.Produced {
		t.Errorf("%d events in Kafka, but the run reported %d", n, s.Produced)
	}
	if again, _, _ := m.Stop(t.Context(), "a"); again != s {
		t.Errorf("stopping again changed the run to %+v", again)
	}
	if _, known, _ := m.Stop(t.Context(), "missing"); known {
		t.Error("an unknown run was stopped")
	}
}

// Dropped connections and brokers that lose leadership are ordinary. They must
// not lose an event or send one twice.
func TestShortOutageLosesNothing(t *testing.T) {
	m, cluster := fake(t)
	cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Err: kerr.NotLeaderForPartition, Count: 1})
	drops := 3
	cluster.ControlKey(int16(kmsg.Produce), func(kmsg.Request) (kmsg.Response, error, bool) {
		if drops == 0 {
			cluster.DropControl()
			return nil, nil, false
		}
		drops--
		cluster.KeepControl()
		return nil, errors.New("connection cut"), true
	})
	start(t, m, "a", 1, Config{Count: 2000, RatePerSecond: 20_000})
	if s := wait(t, m, "a", ended); s.State != Completed || s.Produced != 2000 {
		t.Fatalf("run = %+v", s)
	}
	if n := len(read(t, cluster)); n != 2000 {
		t.Errorf("%d events, want 2000", n)
	}
}

func TestRefusedEventsFailTheRun(t *testing.T) {
	m, cluster := fake(t)
	cluster.Fault(kfake.Fault{Keys: []kmsg.Key{kmsg.Produce}, Err: kerr.TopicAuthorizationFailed, Count: -1})
	start(t, m, "a", 1, Config{Count: 1000, RatePerSecond: 1000})
	s := wait(t, m, "a", ended)
	if s.State != Failed || !strings.Contains(s.Error, "Kafka did not accept an event") {
		t.Errorf("run = %+v", s)
	}
}

func TestOldRunsAreForgottenButNotActiveOnes(t *testing.T) {
	m, _ := fake(t)
	start(t, m, "active", 1, Config{Count: 1_000_000, RatePerSecond: 1})
	for i := range keep + 5 {
		id := fmt.Sprint(i)
		start(t, m, id, 1, Config{Count: 1, RatePerSecond: 20_000})
		wait(t, m, id, ended)
	}
	if _, ok := m.Get("active"); !ok {
		t.Error("a running run was forgotten")
	}
	if _, ok := m.Get("0"); ok || len(m.order) > keep || len(m.runs) != len(m.order) {
		t.Errorf("kept %d runs, limit %d", len(m.runs), keep)
	}
}

func TestSecurity(t *testing.T) {
	for mechanism, ok := range map[string]bool{"": true, "PLAIN": true, "SCRAM-SHA-256": true, "SCRAM-SHA-512": true, "plain": false, "GSSAPI": false} {
		if _, err := Security(true, mechanism, "u", "p"); (err == nil) != ok {
			t.Errorf("%q: err = %v", mechanism, err)
		}
	}
}
