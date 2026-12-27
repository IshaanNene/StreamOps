// Package monitor probes each service and samples Kafka on a fixed interval.
// It keeps the last good reading and says how old it is; it never presents an
// old value as current.
package monitor

import (
	"context"
	"math"
	"sync"
	"time"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/kafka"
)

const (
	interval     = 2 * time.Second
	probeTimeout = 5 * time.Second
	history      = 150 // 5 minutes
	recentRuns   = 5
)

type Probe struct {
	Name api.ServiceHealthName
	// Check returns the service's version, if it has one.
	Check func(context.Context) (string, error)
}

type Monitor struct {
	probes  []Probe
	sample  func(context.Context) (kafka.Sample, error)
	runs    func(context.Context, int) ([]api.GeneratorRun, error)
	publish func(string, any)

	mu         sync.Mutex
	health     map[api.ServiceHealthName]api.ServiceHealth
	last       *kafka.Sample
	rates      map[string]float32
	throughput []api.ThroughputPoint
	generators []api.GeneratorRun
}

func New(probes []Probe, sample func(context.Context) (kafka.Sample, error),
	runs func(context.Context, int) ([]api.GeneratorRun, error), publish func(string, any)) *Monitor {
	m := &Monitor{probes: probes, sample: sample, runs: runs, publish: publish,
		health: map[api.ServiceHealthName]api.ServiceHealth{}, rates: map[string]float32{},
		throughput: []api.ThroughputPoint{}, generators: []api.GeneratorRun{}}
	now := time.Now().UTC()
	for _, p := range probes {
		m.health[p.Name] = api.ServiceHealth{Name: p.Name, Status: api.Unknown, Since: now, CheckedAt: now}
	}
	return m
}

// Run blocks until ctx is done. Each check has its own loop, so one hanging
// service cannot delay news about the others.
func (m *Monitor) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for _, p := range m.probes {
		wg.Go(func() { every(ctx, interval, func(c context.Context) { m.probe(c, p) }) })
	}
	wg.Go(func() {
		every(ctx, interval, func(c context.Context) {
			m.takeSample(c)
			m.publish("overview", m.Overview())
		})
	})
	wg.Go(func() { every(ctx, interval, m.loadRuns) })
	wg.Wait()
}

func every(ctx context.Context, d time.Duration, fn func(context.Context)) {
	t := time.NewTicker(d)
	defer t.Stop()
	for {
		c, cancel := context.WithTimeout(ctx, probeTimeout)
		fn(c)
		cancel()
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

func (m *Monitor) probe(ctx context.Context, p Probe) {
	start := time.Now()
	version, err := p.Check(ctx)
	if ctx.Err() == context.Canceled {
		return // shutting down
	}
	now := time.Now().UTC()
	h := api.ServiceHealth{Name: p.Name, Status: api.Up, Since: now, CheckedAt: now}
	if err != nil {
		text := err.Error()
		h.Status, h.Error = api.Down, &text
	} else {
		ms := float32(now.Sub(start).Microseconds()) / 1000
		h.LatencyMs = &ms
		if version != "" {
			h.Version = &version
		}
	}
	m.mu.Lock()
	changed := true
	if prev := m.health[p.Name]; prev.Status == h.Status {
		h.Since = prev.Since
		changed = false
	}
	m.health[p.Name] = h
	m.mu.Unlock()
	if changed { // do not wait for the next sample, which is slow in an outage
		m.publish("overview", m.Overview())
	}
}

func (m *Monitor) takeSample(ctx context.Context) {
	s, err := m.sample(ctx)
	if ctx.Err() == context.Canceled {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	point := api.ThroughputPoint{At: time.Now().UTC()}
	if err != nil {
		m.rates = map[string]float32{}
	} else {
		var total *float32
		m.rates, total = rates(m.last, s)
		point.EventsPerSecond = total
		m.last = &s
	}
	m.throughput = append(m.throughput, point)
	if n := len(m.throughput) - history; n > 0 {
		m.throughput = append([]api.ThroughputPoint{}, m.throughput[n:]...)
	}
}

// rates compares two samples. After an outage the gap is too long to say when
// the events arrived, so there is no rate until the next sample.
func rates(prev *kafka.Sample, cur kafka.Sample) (map[string]float32, *float32) {
	out := map[string]float32{}
	if prev == nil {
		return out, nil
	}
	seconds := cur.At.Sub(prev.At).Seconds()
	if seconds <= 0 || seconds > 3*interval.Seconds() {
		return out, nil
	}
	var total float64
	for _, t := range cur.Topics {
		before, ok := prev.Ends[t.Name]
		if !ok {
			before = 0 // created since the last sample
		}
		// A topic deleted and created again goes backwards.
		delta := max(cur.Ends[t.Name]-before, 0)
		r := float64(delta) / seconds
		out[t.Name] = float32(math.Round(r*10) / 10)
		if !t.Internal {
			total += r
		}
	}
	rounded := float32(math.Round(total*10) / 10)
	return out, &rounded
}

func (m *Monitor) loadRuns(ctx context.Context) {
	runs, err := m.runs(ctx, recentRuns)
	if err != nil {
		runs = []api.GeneratorRun{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.generators = runs
}

// Rate is a topic's current throughput, if known.
func (m *Monitor) Rate(topic string) *float32 {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.rates[topic]; ok {
		return &r
	}
	return nil
}

func (m *Monitor) Overview() api.Overview {
	m.mu.Lock()
	defer m.mu.Unlock()
	o := api.Overview{At: time.Now().UTC(), SampleIntervalMs: int(interval.Milliseconds()),
		Services: make([]api.ServiceHealth, 0, len(m.probes)),
		// The slice is appended to in place, so readers get their own copy.
		Throughput: append([]api.ThroughputPoint{}, m.throughput...),
		Generators: m.generators}
	for _, p := range m.probes {
		o.Services = append(o.Services, m.health[p.Name])
	}
	if s := m.last; s != nil {
		k := api.KafkaSummary{Groups: s.Groups, TotalLag: s.TotalLag, SampledAt: s.At.UTC()}
		for _, t := range s.Topics {
			k.UnderReplicated += t.UnderReplicated
			if !t.Internal {
				k.Topics++
				k.Partitions += t.Partitions
				k.Messages += t.Messages
			}
		}
		o.Kafka = &k
	}
	return o
}
