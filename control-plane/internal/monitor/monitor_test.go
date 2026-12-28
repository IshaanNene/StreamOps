package monitor

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/kafka"
)

func sampleAt(at time.Time, ends map[string]int64) kafka.Sample {
	s := kafka.Sample{At: at, Ends: ends}
	for name := range ends {
		s.Topics = append(s.Topics, api.Topic{Name: name, Internal: name == "__internal", Messages: ends[name]})
	}
	return s
}

func TestRates(t *testing.T) {
	t0 := time.Now()
	prev := sampleAt(t0, map[string]int64{"a": 100, "recreated": 500, "__internal": 0})
	cur := sampleAt(t0.Add(2*time.Second), map[string]int64{"a": 300, "recreated": 10, "new": 40, "__internal": 1000})
	got, total := rates(&prev, cur)
	if got["a"] != 100 || got["recreated"] != 0 || got["new"] != 20 {
		t.Errorf("rates = %v", got)
	}
	if total == nil || *total != 120 {
		t.Errorf("total = %v, want 120 without internal topics", total)
	}
	if _, total := rates(nil, cur); total != nil {
		t.Error("the first sample cannot have a rate")
	}
	late := sampleAt(t0.Add(time.Minute), map[string]int64{"a": 9000})
	if _, total := rates(&prev, late); total != nil {
		t.Error("a rate was reported across an outage")
	}
}

func TestOutageKeepsLastSampleAndLeavesAGap(t *testing.T) {
	var fail bool
	m := New(nil, func(context.Context) (kafka.Sample, error) {
		if fail {
			return kafka.Sample{}, errors.New("down")
		}
		return sampleAt(time.Now(), map[string]int64{"a": 7}), nil
	}, nil, nil)
	m.takeSample(context.Background())
	fail = true
	m.takeSample(context.Background())
	o := m.Overview()
	if o.Kafka == nil || o.Kafka.Messages != 7 {
		t.Fatalf("last sample was lost: %+v", o.Kafka)
	}
	if last := o.Throughput[len(o.Throughput)-1]; last.EventsPerSecond != nil {
		t.Errorf("outage was recorded as %v events/s", *last.EventsPerSecond)
	}
	if m.Rate("a") != nil {
		t.Error("a stale rate is still reported")
	}
}

// synctest gives the test its own clock. On the real one two checks can land on
// the same tick, which some machines make far longer than others.
func TestSinceMarksTheChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var err error
		p := Probe{Name: api.Kafka, Check: func(context.Context) (string, error) { return "", err }}
		m := New([]Probe{p}, nil, nil, func(string, any) {})
		check := func() api.ServiceHealth {
			time.Sleep(interval)
			m.probe(t.Context(), p)
			return m.Overview().Services[0]
		}
		up := check()
		if again := check(); !again.Since.Equal(up.Since) || !again.CheckedAt.After(up.CheckedAt) {
			t.Error("since must stay put while the status is unchanged")
		}
		err = errors.New("refused")
		if down := check(); down.Status != api.Down || !down.Since.After(up.Since) || down.Error == nil {
			t.Errorf("down = %+v", down)
		}
	})
}
