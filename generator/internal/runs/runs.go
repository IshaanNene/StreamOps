// Package runs produces orders to Kafka at a steady rate. Runs live in memory:
// the control plane owns their history and notices if this service restarts.
package runs

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"golang.org/x/time/rate"

	"github.com/IshaanNene/StreamOps/generator/internal/orders"
)

type Config struct {
	Topic          string  `json:"topic"`
	Count          int64   `json:"count"`
	RatePerSecond  int     `json:"rate_per_second"`
	MalformedRatio float64 `json:"malformed_ratio"`
	DiscountRatio  float64 `json:"discount_ratio"`
}

func (c Config) Validate() error {
	if c.Topic == "" || c.Count < 1 || c.RatePerSecond < 1 {
		return errors.New("topic, count and rate_per_second are required")
	}
	return nil
}

type State string

const (
	Running   State = "running"
	Completed State = "completed"
	Stopped   State = "stopped"
	Failed    State = "failed"
)

type Status struct {
	State     State  `json:"state"`
	Produced  int64  `json:"produced"`
	Malformed int64  `json:"malformed"`
	Error     string `json:"error,omitempty"`
}

// Runs survive a Kafka outage shorter than this, then fail.
const deliveryTimeout = 60 * time.Second

// keep bounds memory; the control plane reads a finished run within a second.
const keep = 200

type run struct {
	mu     sync.Mutex
	status Status
	cancel context.CancelFunc
	done   chan struct{}
}

func (r *run) snapshot() Status {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.status
}

type Manager struct {
	ctx      context.Context
	brokers  []string
	security []kgo.Opt
	wg       sync.WaitGroup

	mu    sync.Mutex
	runs  map[string]*run
	order []string
}

// NewManager ties every run to ctx; Wait blocks until they have stopped.
func NewManager(ctx context.Context, brokers []string, security ...kgo.Opt) *Manager {
	return &Manager{ctx: ctx, brokers: brokers, security: security, runs: map[string]*run{}}
}

func (m *Manager) Wait() { m.wg.Wait() }

func (m *Manager) Get(id string) (Status, bool) {
	m.mu.Lock()
	r, ok := m.runs[id]
	m.mu.Unlock()
	if !ok {
		return Status{}, false
	}
	return r.snapshot(), true
}

// Start is idempotent: a known ID returns that run instead of starting another.
func (m *Manager) Start(id string, seed int64, cfg Config) (Status, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.runs[id]; ok {
		return r.snapshot(), nil
	}
	cl, err := kgo.NewClient(append([]kgo.Opt{
		kgo.SeedBrokers(m.brokers...),
		kgo.ClientID("streamops-generator"),
		kgo.DefaultProduceTopic(cfg.Topic),
		kgo.ProducerLinger(5 * time.Millisecond),
		kgo.RecordDeliveryTimeout(deliveryTimeout),
		kgo.MaxBufferedRecords(20_000),
	}, m.security...)...)
	if err != nil {
		return Status{}, err
	}
	ctx, cancel := context.WithCancel(m.ctx)
	r := &run{status: Status{State: Running}, cancel: cancel, done: make(chan struct{})}
	m.runs[id] = r
	m.order = append(m.order, id)
	m.forget()
	m.wg.Go(func() {
		defer cl.Close()
		defer close(r.done)
		defer cancel()
		r.produce(ctx, cl, seed, cfg)
		s := r.snapshot()
		slog.Info("run ended", "run", id, "state", s.State, "produced", s.Produced, "malformed", s.Malformed, "error", s.Error)
	})
	return r.snapshot(), nil
}

// Stop waits for in-flight events, so the count it returns is final.
func (m *Manager) Stop(ctx context.Context, id string) (Status, bool, error) {
	m.mu.Lock()
	r, ok := m.runs[id]
	m.mu.Unlock()
	if !ok {
		return Status{}, false, nil
	}
	r.cancel()
	select {
	case <-r.done:
		return r.snapshot(), true, nil
	case <-ctx.Done():
		return Status{}, true, fmt.Errorf("waiting for in-flight events: %w", ctx.Err())
	}
}

// forget drops the oldest finished runs. The caller holds m.mu.
func (m *Manager) forget() {
	for i := 0; len(m.order) > keep && i < len(m.order); {
		if id := m.order[i]; m.runs[id].snapshot().State != Running {
			delete(m.runs, id)
			m.order = append(m.order[:i], m.order[i+1:]...)
			continue
		}
		i++
	}
}

func (r *run) produce(ctx context.Context, cl *kgo.Client, seed int64, cfg Config) {
	ctx, abort := context.WithCancelCause(ctx)
	defer abort(nil)

	// Waiting for small batches is far cheaper than waiting for every event.
	// The limiter never saves up more than one batch, so after an outage the
	// run continues at its rate instead of bursting.
	batch := max(1, cfg.RatePerSecond/100)
	limiter := rate.NewLimiter(rate.Limit(cfg.RatePerSecond), batch)
	mix := orders.Config{MalformedRatio: cfg.MalformedRatio, DiscountRatio: cfg.DiscountRatio}
	traceRatio := 1.0
	if cfg.RatePerSecond > 200 {
		traceRatio = 0.01
	}

	for i := int64(0); i < cfg.Count; {
		n := min(int64(batch), cfg.Count-i)
		if limiter.WaitN(ctx, int(n)) != nil {
			break
		}
		for range n {
			at := time.Now()
			e := orders.Make(mix, seed, i, at)
			i++
			// Events are sent with a background context: a stop should not
			// throw away events that are already on their way.
			cl.Produce(context.WithoutCancel(ctx), record(e, at, traceRatio), func(_ *kgo.Record, err error) {
				if err != nil {
					abort(err)
					return
				}
				r.mu.Lock()
				defer r.mu.Unlock()
				r.status.Produced++
				if e.Defect != "" {
					r.status.Malformed++
				}
			})
		}
	}
	flushErr := cl.Flush(context.WithoutCancel(ctx))

	r.mu.Lock()
	defer r.mu.Unlock()
	cause := context.Cause(ctx)
	switch {
	case cause != nil && !errors.Is(cause, context.Canceled):
		r.status.State, r.status.Error = Failed, "Kafka did not accept an event: "+cause.Error()
	case flushErr != nil:
		r.status.State, r.status.Error = Failed, flushErr.Error()
	case r.status.Produced == cfg.Count:
		r.status.State = Completed
	default:
		r.status.State = Stopped
	}
}

func record(e orders.Event, at time.Time, traceRatio float64) *kgo.Record {
	sampled := "00"
	if e.Sample < traceRatio {
		sampled = "01"
	}
	rec := &kgo.Record{Key: []byte(e.Key), Value: e.Value, Timestamp: at, Headers: []kgo.RecordHeader{
		{Key: "streamops-event-id", Value: []byte(e.ID)},
		{Key: "streamops-event-ts", Value: []byte(at.UTC().Format(time.RFC3339Nano))},
		{Key: "traceparent", Value: []byte("00-" + e.TraceID + "-" + e.SpanID + "-" + sampled)},
	}}
	if e.Defect != "" {
		// Lets people and tests find broken events. Pipelines must not rely on it.
		rec.Headers = append(rec.Headers, kgo.RecordHeader{Key: "streamops-gen-defect", Value: []byte(e.Defect)})
	}
	return rec
}
