package recovery

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/kafka"
	"github.com/IshaanNene/StreamOps/control-plane/internal/pipeline"
	"github.com/IshaanNene/StreamOps/control-plane/internal/store"
)

const (
	stepTimeout = 40 * time.Second
	// How long nothing may happen, on top of the time that checkpoints take,
	// before the events without an outcome are given up on.
	giveUpAfter       = 5 * time.Minute
	giveUpAfterCancel = time.Minute
	settleBatch       = 1000
)

// Ledger is what the PostgreSQL sink wrote about replayed events: for each
// event, by its original coordinates, the outcome at each sink node.
type Ledger interface {
	Outcomes(ctx context.Context, replay uuid.UUID, origins []string) (map[string]map[string]string, error)
}

// Replayer sends failed events again and follows each to its outcome.
//
// Everything it has done is in the database or can be found in Kafka, so a
// control plane that is killed at any point carries on where it was.
type Replayer struct {
	store     *store.Store
	kafka     Kafka
	ledger    Ledger
	collector *Collector
	publish   func(string, any)
	wake      chan struct{}
}

func NewReplayer(s *store.Store, k Kafka, l Ledger, c *Collector, publish func(string, any)) *Replayer {
	return &Replayer{store: s, kafka: k, ledger: l, collector: c, publish: publish, wake: make(chan struct{}, 1)}
}

// Wake looks for a new replay now instead of at the next interval.
func (r *Replayer) Wake() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

func (r *Replayer) Run(ctx context.Context) {
	var wg sync.WaitGroup
	defer wg.Wait()
	following := sync.Map{}
	for {
		ids, _ := r.store.ActiveReplays(ctx) // PostgreSQL being down is reported by the health probe
		for _, id := range ids {
			if _, already := following.LoadOrStore(id, true); !already {
				wg.Go(func() {
					defer following.Delete(id)
					r.follow(ctx, id)
				})
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-r.wake:
		case <-time.After(interval):
		}
	}
}

func (r *Replayer) follow(ctx context.Context, id uuid.UUID) {
	f := &following{Replayer: r, id: id}
	for ctx.Err() == nil {
		began := time.Now()
		done, err := f.round(ctx)
		if done {
			return
		}
		pause := interval - time.Since(began)
		if err != nil {
			slog.Warn("replay", "replay", id, "error", err)
			pause = 2 * interval
		}
		select {
		case <-ctx.Done():
		case <-time.After(max(pause, 10*time.Millisecond)):
		}
	}
}

// following is one replay in the memory of this process.
type following struct {
	*Replayer
	id uuid.UUID
	// scanned means that the database knows of everything in the replay topic.
	scanned bool
	shown   api.Replay
	paced   time.Time // when sending began, for the rate
	sent    int
}

func (f *following) round(ctx context.Context) (done bool, err error) {
	// Shutdown must not leave events sent and not recorded, if it can be helped.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stepTimeout)
	defer cancel()
	a, err := f.store.ActiveReplay(ctx, f.id)
	if err != nil {
		return false, err
	}
	why := ""
	switch {
	case a.EndedAt != nil:
		f.show(ctx)
		return true, nil
	case !a.Running && a.CancelledAt == nil:
		why = "The pipeline is not running. The replay goes on when it is."
	case !a.OnTarget && a.State == api.ReplayStateProducing:
		why = fmt.Sprintf("Version %d is not running any more. Deploy it to send the rest, or cancel the replay.", a.TargetVersion)
	}
	if err = f.step(ctx, &a); err != nil {
		f.scanned = false // what was sent last may be unknown
		if e := apperr.From(err); e.Code == apperr.CodeUnavailable {
			why = "Can't reach " + e.Service + "."
		} else {
			why = "Something went wrong. The control plane log has the details."
		}
	}
	if _, e := f.store.SetReplayWaiting(ctx, f.id, why); e != nil {
		err = errors.Join(err, e)
	}
	f.show(ctx)
	return false, err
}

// show tells the console about progress.
func (f *following) show(ctx context.Context) {
	if now, err := f.store.GetReplay(ctx, f.id); err == nil && !reflect.DeepEqual(now, f.shown) {
		if now.Counts != f.shown.Counts {
			f.publish("failures", Changed{now.PipelineId})
		}
		f.shown = now
		f.publish("replay", now)
	}
}

func (f *following) step(ctx context.Context, a *store.ActiveReplay) error {
	if a.Offsets == nil {
		if err := f.mark(ctx, a); err != nil {
			return err
		}
	}
	if !f.scanned {
		if err := f.scan(ctx, *a); err != nil {
			return err
		}
		f.scanned = true
	}
	if a.State == api.ReplayStateProducing && a.OnTarget {
		if err := f.send(ctx, *a); err != nil {
			return err
		}
	}
	if err := f.verify(ctx, a); err != nil {
		return err
	}
	_, err := f.store.FinishReplay(ctx, a.Id)
	return err
}

// sinkTopics maps each topic the version writes to onto the nodes that do.
func sinkTopics(s pipeline.Spec) map[string][]string {
	out := map[string][]string{}
	for _, n := range s.Nodes {
		if n.Kind == pipeline.KafkaSink {
			if c, err := pipeline.Config[pipeline.KafkaConfig](n); err == nil {
				out[c.Topic] = append(out[c.Topic], n.Id)
			}
		}
	}
	return out
}

// mark records where the topics end before anything is sent, so that looking
// for this replay's events never has to start from the beginning.
func (f *following) mark(ctx context.Context, a *store.ActiveReplay) error {
	topics := []string{pipeline.ReplayTopic(a.Slug)}
	for t := range sinkTopics(a.Spec) {
		topics = append(topics, t)
	}
	ends, err := f.kafka.Ends(ctx, topics...)
	if err != nil {
		return err
	}
	a.Offsets = map[string]map[int32]int64{}
	for t, at := range ends {
		a.Offsets[t] = at
	}
	return f.store.SetReplayOffsets(ctx, a.Id, a.Offsets)
}

// scan finds events that were sent just before a crash and not recorded.
func (f *following) scan(ctx context.Context, a store.ActiveReplay) error {
	topic := pipeline.ReplayTopic(a.Slug)
	spans, err := f.since(ctx, a, topic)
	if err != nil {
		return err
	}
	var found []store.Sent
	if err := f.kafka.Read(ctx, topic, spans, func(r *kgo.Record) error {
		if ref, ok := replayed(r, a.Id); ok {
			found = append(found, store.Sent{Ref: ref, InReplay: r.Partition, At: r.Offset})
		}
		return nil
	}); err != nil || len(found) == 0 {
		return err
	}
	return f.store.MarkProduced(ctx, a, found)
}

func (f *following) since(ctx context.Context, a store.ActiveReplay, topic string) (map[int32]kafka.Span, error) {
	ends, err := f.kafka.Ends(ctx, topic)
	spans := map[int32]kafka.Span{}
	for p, end := range ends[topic] {
		spans[p] = kafka.Span{Lo: a.Offsets[topic][p], Hi: end}
	}
	return spans, err
}

// replayed reads which failure a record belongs to, if it is from this replay.
func replayed(r *kgo.Record, id uuid.UUID) (store.Ref, bool) {
	if header(r, replayID) != id.String() {
		return store.Ref{}, false
	}
	return store.ParseOrigin(header(r, origin), header(r, replayNode))
}

// record is the event as it was, addressed to the node it failed at. It carries
// the time of sending, because retention would otherwise delete an old event
// before the pipeline has read it.
func record(topic string, id uuid.UUID, i store.Item) *kgo.Record {
	r := &kgo.Record{Topic: topic, Key: i.Key, Value: i.Payload}
	for _, h := range i.Headers {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: h.Key, Value: h.Value})
	}
	for _, h := range [][2]string{{replayID, id.String()}, {replayNode, i.Node}, {origin, i.Origin()}, {originTime, strconv.FormatInt(i.At.UnixMilli(), 10)}} {
		r.Headers = append(r.Headers, kgo.RecordHeader{Key: h[0], Value: []byte(h[1])})
	}
	return r
}

// send sends for about one interval at the chosen rate.
func (f *following) send(ctx context.Context, a store.ActiveReplay) error {
	n := min(max(a.RatePerSecond/10, 1), 500)
	if f.paced.IsZero() {
		f.paced = time.Now()
	}
	for began := time.Now(); time.Since(began) < interval; {
		items, err := f.store.NextItems(ctx, a, n)
		if err != nil {
			return err
		}
		if len(items) == 0 {
			return f.store.SetVerifying(ctx, a.Id)
		}
		if err := f.produce(ctx, a, items); err != nil {
			return err
		}
		f.sent += len(items)
		ahead := time.Duration(f.sent)*time.Second/time.Duration(a.RatePerSecond) - time.Since(f.paced)
		if ahead < -interval { // it was held up, and must not catch up in a burst
			f.paced, f.sent = time.Now(), 0
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(min(max(ahead, 0), interval)):
		}
	}
	return nil
}

func (f *following) produce(ctx context.Context, a store.ActiveReplay, items []store.Item) error {
	topic := pipeline.ReplayTopic(a.Slug)
	var records []*kgo.Record
	var sending []store.Item
	var lost []store.Outcome
	for _, i := range items {
		ok, err := Content(ctx, f.kafka, i.Ref, &i.Content)
		if err != nil {
			return err
		}
		if !ok {
			lost = append(lost, store.Outcome{Failure: i.Failure, State: api.ReplayItemStateCancelled, Error: "Not sent, because Kafka has deleted its content."})
			continue
		}
		records, sending = append(records, record(topic, a.Id, i)), append(sending, i)
	}
	var sent []store.Sent
	var failed error
	for i, err := range f.kafka.Produce(ctx, records) {
		switch {
		case err == nil:
			sent = append(sent, store.Sent{Ref: sending[i].Ref, InReplay: records[i].Partition, At: records[i].Offset})
		case apperr.From(err).Code == apperr.CodeInvalid:
			lost = append(lost, store.Outcome{Failure: sending[i].Failure, State: api.ReplayItemStateCancelled, Error: "Not sent. " + apperr.From(err).Detail})
		default:
			failed = err
		}
	}
	if len(sent) > 0 {
		if err := f.store.MarkProduced(ctx, a, sent); err != nil {
			return errors.Join(failed, err)
		}
	}
	if len(lost) > 0 {
		return errors.Join(failed, f.store.Settle(ctx, a.Id, lost))
	}
	return failed
}

// verify looks for proof. Flink commits its position in the replay topic only
// after a checkpoint, and at that point everything that an earlier event caused
// has been written: rows, ledger entries, sink messages and dead letters. So for
// those events whatever is found now is final.
func (f *following) verify(ctx context.Context, a *store.ActiveReplay) error {
	committed, err := f.kafka.Committed(ctx, pipeline.Group(a.Slug), pipeline.ReplayTopic(a.Slug))
	if err != nil {
		return err
	}
	processed, err := f.store.Processed(ctx, a.Id, committed, 1)
	if err != nil {
		return err
	}
	if len(processed) == 0 {
		return f.timeOut(ctx, *a)
	}
	if err := f.collector.Collect(ctx, a.PipelineId, a.Slug); err != nil {
		return err
	}
	if err := f.readSinks(ctx, a); err != nil {
		return err
	}
	for {
		items, err := f.store.Processed(ctx, a.Id, committed, settleBatch)
		if err != nil || len(items) == 0 {
			return err
		}
		if err := f.settle(ctx, *a, items); err != nil {
			return err
		}
	}
}

func (f *following) settle(ctx context.Context, a store.ActiveReplay, items []store.Item) error {
	tables := map[string]bool{}
	for _, n := range a.Spec.Nodes {
		tables[n.Id] = n.Kind == pipeline.PostgresSink
	}
	var origins []string
	for _, i := range items {
		if slices.ContainsFunc(i.Sinks, func(s string) bool { return tables[s] }) {
			origins = append(origins, i.Origin())
		}
	}
	written := map[string]map[string]string{}
	if len(origins) > 0 {
		var err error
		if written, err = f.ledger.Outcomes(ctx, a.Id, origins); err != nil {
			return err
		}
	}
	var out []store.Outcome
	for _, i := range items {
		found := map[string]string{}
		for _, s := range i.Landed {
			found[s] = string(api.ReplayItemStateApplied)
		}
		for s, o := range written[i.Origin()] {
			found[s] = o
		}
		state, why := decide(i.Sinks, found)
		out = append(out, store.Outcome{Failure: i.Failure, State: state, Error: why})
	}
	return f.store.Settle(ctx, a.Id, out)
}

// decide turns what was found at each sink into one outcome. The event has been
// processed and did not fail.
func decide(expected []string, found map[string]string) (api.ReplayItemState, string) {
	if len(expected) == 0 {
		return api.ReplayItemStateFiltered, ""
	}
	state := api.ReplayItemStateSuperseded
	for _, s := range expected {
		switch found[s] {
		case "":
			return api.ReplayItemStateUnconfirmed, fmt.Sprintf("The pipeline processed it, but %s has no trace of it.", s)
		case string(api.ReplayItemStateApplied):
			state = api.ReplayItemStateApplied
		}
	}
	return state, ""
}

// readSinks looks for this replay's events in the topics that the pipeline writes to.
func (f *following) readSinks(ctx context.Context, a *store.ActiveReplay) error {
	for topic, nodes := range sinkTopics(a.Spec) {
		spans, err := f.since(ctx, *a, topic)
		if err != nil {
			return err
		}
		var found []store.Landed
		if err := f.kafka.Read(ctx, topic, spans, func(r *kgo.Record) error {
			if ref, ok := replayed(r, a.Id); ok {
				for _, n := range nodes {
					found = append(found, store.Landed{Ref: ref, Sink: n})
				}
			}
			return nil
		}); err != nil {
			return err
		}
		if a.Offsets[topic] == nil {
			a.Offsets[topic] = map[int32]int64{}
		}
		for p, s := range spans {
			a.Offsets[topic][p] = s.Hi
		}
		if err := f.store.MarkLanded(ctx, *a, found, a.Offsets); err != nil {
			return err
		}
	}
	return nil
}

func (f *following) timeOut(ctx context.Context, a store.ActiveReplay) error {
	limit := giveUpAfter
	if a.CancelledAt != nil {
		limit = giveUpAfterCancel
	} else if !a.Running {
		return nil // it will read them when it runs again
	}
	limit += 3 * time.Duration(a.Spec.CheckpointIntervalMs) * time.Millisecond
	if a.State != api.ReplayStateVerifying || time.Since(a.Since) < limit {
		return nil
	}
	return f.store.GiveUp(ctx, a.Id, "The pipeline did not get to it in time. It may still do so.")
}
