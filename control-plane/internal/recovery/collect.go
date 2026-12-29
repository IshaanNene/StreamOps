package recovery

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/IshaanNene/StreamOps/control-plane/internal/flink"
	"github.com/IshaanNene/StreamOps/control-plane/internal/kafka"
	"github.com/IshaanNene/StreamOps/control-plane/internal/pipeline"
	"github.com/IshaanNene/StreamOps/control-plane/internal/store"
)

const (
	// group remembers in Kafka how far each dead letter topic was collected.
	group    = "streamops-control-plane"
	interval = time.Second
	// How much is stored in one transaction.
	batchRecords = 500
	batchBytes   = 8 << 20
	roundTimeout = 30 * time.Second
)

// Changed tells the console that a pipeline's failures are not as they were.
type Changed struct {
	PipelineID uuid.UUID `json:"pipeline_id"`
}

// Kafka is the part of the Kafka client that recovery uses.
type Kafka interface {
	Unread(ctx context.Context, group string, topics ...string) (map[string]map[int32]kafka.Span, error)
	Read(ctx context.Context, topic string, spans map[int32]kafka.Span, fn func(*kgo.Record) error) error
	Commit(ctx context.Context, group, topic string, at kafka.Offsets) error
	Committed(ctx context.Context, group, topic string) (kafka.Offsets, error)
	Ends(ctx context.Context, topics ...string) (map[string]kafka.Offsets, error)
	At(ctx context.Context, topic string, partition int32, offset int64) (*kgo.Record, error)
	Produce(ctx context.Context, records []*kgo.Record) []error
}

// Collector copies failed events from the dead letter topics into the database,
// where they can be grouped and searched.
type Collector struct {
	store   *store.Store
	kafka   Kafka
	publish func(string, any)

	mu    sync.Mutex
	locks map[uuid.UUID]*sync.Mutex
	stuck map[uuid.UUID]time.Time // the last exception recorded for each pipeline
}

func NewCollector(s *store.Store, k Kafka, publish func(string, any)) *Collector {
	return &Collector{store: s, kafka: k, publish: publish, locks: map[uuid.UUID]*sync.Mutex{}, stuck: map[uuid.UUID]time.Time{}}
}

func (c *Collector) lock(id uuid.UUID) func() {
	c.mu.Lock()
	l := c.locks[id]
	if l == nil {
		l = &sync.Mutex{}
		c.locks[id] = l
	}
	c.mu.Unlock()
	l.Lock()
	return l.Unlock
}

func (c *Collector) Run(ctx context.Context) {
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		c.round(ctx)
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
	}
}

func (c *Collector) round(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, roundTimeout)
	defer cancel()
	all, err := c.store.Deployed(ctx)
	if err != nil || len(all) == 0 {
		return // PostgreSQL and Kafka being down are reported by their health probes
	}
	var topics []string
	for _, p := range all {
		topics = append(topics, pipeline.DeadLetterTopic(p.Slug))
	}
	unread, err := c.kafka.Unread(ctx, group, topics...)
	if err != nil {
		return
	}
	for _, p := range all {
		if unread[pipeline.DeadLetterTopic(p.Slug)] == nil && !p.Blocking {
			continue
		}
		if err := c.collect(ctx, p); err != nil && ctx.Err() == nil {
			slog.Warn("collect failures", "pipeline", p.Slug, "error", err)
		}
	}
}

func (c *Collector) collect(ctx context.Context, p store.Deployed) error {
	// What the pipeline has got past must be read before its failures are. An
	// event that a fixed version set aside is then already known as such.
	committed := map[string]kafka.Offsets{}
	if p.Blocking {
		topics, err := c.store.BlockedTopics(ctx, p.ID)
		if err != nil {
			return err
		}
		for _, t := range topics {
			if committed[t], err = c.kafka.Committed(ctx, pipeline.Group(p.Slug), t); err != nil {
				return err
			}
		}
	}
	if err := c.Collect(ctx, p.ID, p.Slug); err != nil {
		return err
	}
	for topic, at := range committed {
		n, err := c.store.ResolveBlocking(ctx, p.ID, topic, at)
		if err != nil {
			return err
		}
		if n > 0 {
			c.publish("failures", Changed{p.ID})
		}
	}
	return nil
}

// Collect reads a pipeline's dead letter topic to its end. The offset is
// committed after the database transaction, so a crash repeats work that the
// database then recognises.
func (c *Collector) Collect(ctx context.Context, id uuid.UUID, slug string) error {
	defer c.lock(id)()
	topic := pipeline.DeadLetterTopic(slug)
	unread, err := c.kafka.Unread(ctx, group, topic)
	if err != nil || unread[topic] == nil {
		return err
	}
	var batch []store.NewFailure
	size, done := 0, kafka.Offsets{}
	flush := func() error {
		if len(done) == 0 {
			return nil
		}
		if err := c.store.RecordFailures(ctx, id, batch); err != nil {
			return err
		}
		if err := c.kafka.Commit(ctx, group, topic, done); err != nil {
			return err
		}
		if len(batch) > 0 {
			c.publish("failures", Changed{id})
		}
		batch, size, done = nil, 0, kafka.Offsets{}
		return nil
	}
	if err := c.kafka.Read(ctx, topic, unread[topic], func(r *kgo.Record) error {
		done[r.Partition] = r.Offset + 1
		f, err := parse(r)
		if err != nil {
			slog.Warn("skipped a record in a dead letter topic", "topic", topic, "partition", r.Partition, "offset", r.Offset, "error", err)
			return nil
		}
		if batch, size = append(batch, f), size+len(r.Value); len(batch) >= batchRecords || size >= batchBytes {
			return flush()
		}
		return nil
	}); err != nil {
		return err
	}
	for p, s := range unread[topic] {
		done[p] = s.Hi // the last offsets may hold no record
	}
	return flush()
}

// Blocked records the event that a job is stuck on. Flink's exception names it,
// and Kafka still has it, because the pipeline cannot have gone past it.
func (c *Collector) Blocked(ctx context.Context, d store.Deployment, b flink.BlockingEvent, at time.Time) error {
	c.mu.Lock()
	known := c.stuck[d.PipelineID].Equal(at)
	c.mu.Unlock()
	if known {
		return nil // the reconciler sees the same exception until the job fails again
	}
	r, err := c.kafka.At(ctx, b.Topic, b.Partition, b.Offset)
	if err != nil {
		return err
	}
	if r == nil {
		r = &kgo.Record{Timestamp: at} // retention was faster than the fix
	}
	f := failure(r, store.Ref{Topic: b.Topic, Partition: b.Partition, Offset: b.Offset, Node: b.Node})
	f.VersionID, f.FailedAt, f.Blocking = d.VersionId, at, true
	f.explain(b.Class, b.Message)
	if err := c.store.RecordFailures(ctx, d.PipelineID, []store.NewFailure{f.NewFailure}); err != nil {
		return err
	}
	c.mu.Lock()
	c.stuck[d.PipelineID] = at
	c.mu.Unlock()
	c.publish("failures", Changed{d.PipelineID})
	return nil
}

// Content fills in a payload that was too large for the database: from the
// failed copy, or else from the original. It reports false if both are gone.
func Content(ctx context.Context, k Kafka, ref store.Ref, c *store.Content) (bool, error) {
	if !c.Missing() {
		return true, nil
	}
	if c.DLQPartition != nil && c.DLQOffset != nil {
		// The topic may have been deleted and made again, so check that it is the same event.
		if r, err := k.At(ctx, c.DLQTopic, *c.DLQPartition, *c.DLQOffset); err != nil {
			return false, err
		} else if r != nil && header(r, errorPrefix+"origin") == ref.Origin() && len(r.Value) == *c.Size {
			c.Payload = r.Value
			return true, nil
		}
	}
	r, err := k.At(ctx, ref.Topic, ref.Partition, ref.Offset)
	if err != nil || r == nil || len(r.Value) != *c.Size {
		return false, err
	}
	c.Payload = r.Value
	return true, nil
}
