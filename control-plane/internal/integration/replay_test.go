//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/flink"
	"github.com/IshaanNene/StreamOps/control-plane/internal/kafka"
	"github.com/IshaanNene/StreamOps/control-plane/internal/ops"
	"github.com/IshaanNene/StreamOps/control-plane/internal/pipeline"
	"github.com/IshaanNene/StreamOps/control-plane/internal/recovery"
	"github.com/IshaanNene/StreamOps/control-plane/internal/server"
	"github.com/IshaanNene/StreamOps/control-plane/internal/sinkdb"
	"github.com/IshaanNene/StreamOps/control-plane/internal/store"
	"github.com/IshaanNene/StreamOps/control-plane/internal/stream"
)

// replayTest is a pipeline whose runner is played by the test.
type replayTest struct {
	*pipelineTest
	kafka  *kafka.Client
	topic  string
	slug   string
	copies string // the topic of its Kafka sink
	sink   *pgx.Conn
	ledger *sinkdb.Catalog
	all    *recovery.Collector
}

func newReplayTest(t *testing.T) *replayTest {
	_, s := ready(t)
	ctx, kc, topic := setup(t, 2)
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Minute)
	t.Cleanup(cancel)
	url, db := sinkDatabase(t)
	if _, err := db.Exec(ctx, `CREATE TABLE streamops_replay_ledger (replay_id uuid, node_id text, origin text, event_id text, outcome text, PRIMARY KEY (replay_id, node_id, origin))`); err != nil {
		t.Fatal(err)
	}
	r := &replayTest{&pipelineTest{t, ctx, s, uuid.Must(uuid.NewV7())}, kc, topic, "p" + topic[2:], topic + "-copy", db, sinkdb.New(url, ""),
		recovery.NewCollector(s, kc, func(string, any) {})}
	must[bool](t)(kc.CreateTopic(ctx, r.copies, 1, nil))
	r.ok(kc.CreatePipelineTopic(ctx, pipeline.DeadLetterTopic(r.slug)))
	r.ok(kc.CreatePipelineTopic(ctx, pipeline.ReplayTopic(r.slug)))
	spec := pipelineSpec(topic)
	spec.Nodes = []api.PipelineNode{spec.Nodes[0], {Id: "price", Kind: api.Map, Config: json.RawMessage(`{"set":{"t":"event.a"}}`)},
		{Id: "store", Kind: api.SinkPostgres, Config: json.RawMessage(`{"table":"orders","key":["id"]}`)}, {Id: "copy", Kind: api.SinkKafka, Config: json.RawMessage(`{"topic":"` + r.copies + `"}`)}}
	spec.Edges = [][]string{{"in", "price"}, {"price", "store"}, {"price", "copy"}}
	r.ok(r.do(api.PipelineCreate, func(tx pgx.Tx) error {
		return store.InsertPipeline(ctx, tx, r.id, api.CreatePipelineRequest{Name: "Orders", Slug: r.slug, Spec: spec})
	}))
	r.ok(r.deploy(1, false))
	r.move(r.work().Next, store.Change{State: api.DeploymentStateStarting})
	r.move(r.work().Active, store.Change{State: api.DeploymentStateRunning})
	return r
}

// deadLetter is what the runner writes when an event fails.
func (r *replayTest) deadLetter(offset int64, node, message string, more ...kgo.RecordHeader) *kgo.Record {
	h := []kgo.RecordHeader{{Key: "mine", Value: []byte{0, 255}}}
	for k, v := range map[string]string{"node": node, "class": "expression", "message": message, "version": r.version(1).Id.String(),
		"origin": fmt.Sprintf("%s:0:%d", r.topic, offset), "origin-ts": "1000"} {
		h = append(h, kgo.RecordHeader{Key: "streamops-error-" + k, Value: []byte(v)})
	}
	return &kgo.Record{Topic: pipeline.DeadLetterTopic(r.slug), Key: []byte("k"), Value: fmt.Appendf(nil, `{"a":%d}`, offset), Headers: append(h, more...)}
}

func (r *replayTest) fail(n int) {
	r.Helper()
	var all []*kgo.Record
	for i := range n {
		all = append(all, r.deadLetter(int64(i), "price", fmt.Sprintf("bad\x00value %d", i)))
	}
	produce(r.T, r.ctx, all...)
	r.ok(r.all.Collect(r.ctx, r.id, r.slug))
}

func (r *replayTest) draft(sel api.FailureSelection, rate int) api.Replay {
	r.Helper()
	p := must[api.Pipeline](r.T)(r.s.GetPipeline(r.ctx, r.id))
	var items []store.NewItem
	_, err := r.s.SelectFailures(r.ctx, p, sel, func(f store.Selected) error {
		i := store.NewItem{FailureID: f.ID, Sinks: []string{"copy", "store"}}
		if f.Offset%7 == 6 {
			i.Sinks = nil // a filter in the fixed version drops these
		} else if sel.Status != nil {
			i.Sinks = []string{"store"} // a Kafka topic really gets another copy, so only a table can stay as it was
		}
		items = append(items, i)
		return nil
	})
	r.ok(err)
	return must[api.Replay](r.T)(r.s.CreateReplay(r.ctx, api.CreateReplayRequest{PipelineId: r.id, TargetVersionId: r.version(1).Id, Selection: sel}, rate, api.ReplayPreflight{}, items))
}

func (r *replayTest) start(id uuid.UUID) error {
	return r.do(api.ReplayStart, func(tx pgx.Tx) error { return store.StartReplay(r.ctx, tx, id) })
}

func (r *replayTest) failures(f api.FailureFilter) []api.Failure {
	r.Helper()
	return must[[]api.Failure](r.T)(r.s.ListFailures(r.ctx, r.id, f, nil, nil, 1000))
}

// run plays the runner: it reads the replay topic, gives each event the outcome
// that its offset stands for, and commits like a checkpoint does.
func (r *replayTest) run(ctx context.Context) {
	cl, _ := kgo.NewClient(kgo.SeedBrokers(brokers))
	defer cl.Close()
	topic, group := pipeline.ReplayTopic(r.slug), pipeline.Group(r.slug)
	applied := map[string]bool{}
	for ctx.Err() == nil {
		time.Sleep(200 * time.Millisecond)
		unread, err := r.kafka.Unread(ctx, group, topic)
		if err != nil || unread == nil {
			continue
		}
		done := kafka.Offsets{}
		err = r.kafka.Read(ctx, topic, unread[topic], func(e *kgo.Record) error {
			done[e.Partition] = e.Offset + 1
			h := map[string]string{}
			var replay []kgo.RecordHeader
			for _, x := range e.Headers {
				h[x.Key] = string(x.Value)
				if strings.HasPrefix(x.Key, "streamops-") {
					replay = append(replay, x)
				}
			}
			origin := h["streamops-origin"]
			var offset int64
			fmt.Sscanf(origin[strings.LastIndex(origin, ":")+1:], "%d", &offset)
			write := func(node, outcome string) error {
				_, err := r.sink.Exec(ctx, `INSERT INTO streamops_replay_ledger VALUES ($1, $2, $3, 'e', $4) ON CONFLICT DO NOTHING`, h["streamops-replay-id"], node, origin, outcome)
				return err
			}
			switch offset % 7 {
			case 6: // filtered
				return nil
			case 5: // fails again
				return cl.ProduceSync(ctx, r.deadLetter(offset, "price", "still bad", append(replay, kgo.RecordHeader{Key: "streamops-error-passed", Value: []byte("false")})...)).FirstErr()
			case 4: // fails at the next step
				return cl.ProduceSync(ctx, r.deadLetter(offset, "store", "refused", append(replay, kgo.RecordHeader{Key: "streamops-error-passed", Value: []byte("true")})...)).FirstErr()
			case 3: // vanishes on its way to the Kafka sink
				return write("store", "applied")
			}
			outcome := "applied"
			if applied[origin] {
				outcome = "superseded"
			}
			applied[origin] = true
			return errors.Join(write("store", outcome), cl.ProduceSync(ctx, &kgo.Record{Topic: r.copies, Headers: replay}).FirstErr())
		})
		if err == nil {
			err = r.kafka.Commit(ctx, group, topic, done)
		}
		if err != nil && ctx.Err() == nil {
			r.Error(err)
		}
	}
}

// shaky makes the replayer die, or lose the answer, before or after any call.
type shaky struct {
	*kafka.Client
	calls, deaths atomic.Int32
}

func (s *shaky) strike() error {
	s.calls.Add(1)
	switch rand.IntN(9) {
	case 0:
		s.deaths.Add(1)
		runtime.Goexit()
	case 1:
		return apperr.Unavailable("kafka", errors.New("shaky"))
	}
	return nil
}

func (s *shaky) Committed(ctx context.Context, group, topic string) (kafka.Offsets, error) {
	if err := s.strike(); err != nil {
		return nil, err
	}
	return s.Client.Committed(ctx, group, topic)
}

func (s *shaky) Ends(ctx context.Context, topics ...string) (map[string]kafka.Offsets, error) {
	if err := s.strike(); err != nil {
		return nil, err
	}
	return s.Client.Ends(ctx, topics...)
}

func (s *shaky) Produce(ctx context.Context, all []*kgo.Record) []error {
	n := len(all)
	if rand.IntN(4) == 0 {
		n = rand.IntN(n + 1) // only some get through
	}
	out := s.Client.Produce(ctx, all[:n])
	err := s.strike()
	for i := range out {
		out[i] = errors.Join(out[i], err)
	}
	for range len(all) - n {
		out = append(out, apperr.Unavailable("kafka", errors.New("shaky")))
	}
	return out
}

func (r *replayTest) await(id uuid.UUID, done func(api.Replay) bool) api.Replay {
	r.Helper()
	for {
		got := must[api.Replay](r.T)(r.s.GetReplay(r.ctx, id))
		if done(got) {
			return got
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func ended(x api.Replay) bool { return x.EndedAt != nil }

func TestReplaySurvivesAnything(t *testing.T) {
	t.Parallel()
	r := newReplayTest(t)
	const n = 210
	r.fail(n)
	groups := must[[]api.FailureGroup](t)(r.s.FailureGroups(r.ctx, r.id, api.FailureFilterOpen))
	if len(groups) != 1 || groups[0].Count != n || groups[0].NodeId != "price" {
		t.Fatalf("got %+v", groups)
	}

	ctx, cancel := context.WithCancel(r.ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() { r.run(ctx) })
	k := &shaky{Client: r.kafka}
	wg.Go(func() {
		recovery.NewReplayer(r.s, k, r.ledger, recovery.NewCollector(r.s, r.kafka, func(string, any) {}), func(string, any) {}).Run(ctx)
	})

	first := r.draft(api.FailureSelection{Fingerprints: &[]string{groups[0].Fingerprint}}, 100)
	r.ok(r.start(first.Id))
	wantCode(t, r.start(first.Id), apperr.CodeConflict)
	got := r.await(first.Id, ended)
	const each = n / 7
	if want := (api.ReplayCounts{Applied: 3 * each, Unconfirmed: each, FailedLater: each, FailedAgain: each, Filtered: each}); got.Counts != want || got.State != api.ReplayStateCompleted {
		t.Errorf("got  %+v (%s)\nwant %+v", got.Counts, got.State, want)
	}
	t.Logf("the replayer died %d times in %d calls", k.deaths.Load(), k.calls.Load())

	sent := map[string]int{}
	topic := pipeline.ReplayTopic(r.slug)
	ends := must[map[string]kafka.Offsets](t)(r.kafka.Ends(r.ctx, topic))
	r.ok(r.kafka.Read(r.ctx, topic, map[int32]kafka.Span{0: {Lo: 0, Hi: ends[topic][0]}}, func(e *kgo.Record) error {
		for _, h := range e.Headers {
			if h.Key == "streamops-origin" {
				sent[string(h.Value)]++
			}
		}
		return nil
	}))
	for origin, times := range sent {
		if times != 1 {
			t.Errorf("%s was sent %d times", origin, times)
		}
	}
	if len(sent) != n {
		t.Errorf("%d events were sent", len(sent))
	}

	r.ok(r.all.Collect(r.ctx, r.id, r.slug))
	open := map[string]int{}
	for _, f := range r.failures(api.FailureFilterOpen) {
		open[fmt.Sprintf("%s %d %d", f.NodeId, f.SourceOffset%7, f.FailureCount)]++
	}
	if len(open) != 3 || open["price 3 1"] != each || open["price 5 2"] != each || open["store 4 1"] != each {
		t.Errorf("open failures are %v", open)
	}

	// Reading the dead letter topic from the start again changes nothing.
	before := fmt.Sprint(r.failures(api.FailureFilterOpen), r.failures(api.FailureFilterResolved))
	r.ok(r.kafka.Commit(r.ctx, "streamops-control-plane", pipeline.DeadLetterTopic(r.slug), kafka.Offsets{0: 0}))
	r.ok(r.all.Collect(r.ctx, r.id, r.slug))
	if fmt.Sprint(r.failures(api.FailureFilterOpen), r.failures(api.FailureFilterResolved)) != before {
		t.Error("collecting twice changed the failures")
	}

	// Sending what was applied once more is safe, and shows that nothing changed.
	var ids []uuid.UUID
	for _, f := range r.failures(api.FailureFilterResolved) {
		if f.SourceOffset%7 < 3 {
			ids = append(ids, f.Id)
		}
	}
	again := r.draft(api.FailureSelection{Status: p(api.FailureSelectionStatusResolved), Ids: &ids}, 1000)
	r.ok(r.start(again.Id))
	if got := r.await(again.Id, ended); got.Counts != (api.ReplayCounts{Superseded: 3 * each}) {
		t.Errorf("the second replay did %+v", got.Counts)
	}
	if n := len(r.failures(api.FailureFilterResolved)); n != 5*each {
		t.Errorf("%d are resolved", n)
	}
}

func TestCancelReplay(t *testing.T) {
	t.Parallel()
	r := newReplayTest(t)
	r.fail(3)
	ctx, cancel := context.WithCancel(r.ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() { r.run(ctx) })
	wg.Go(func() {
		recovery.NewReplayer(r.s, r.kafka, r.ledger, r.all, func(string, any) {}).Run(ctx)
	})
	a, b := r.draft(api.FailureSelection{}, 1), r.draft(api.FailureSelection{}, 1000)
	r.ok(r.start(a.Id))
	wantCode(t, r.start(b.Id), apperr.CodeConflict)
	r.await(a.Id, func(x api.Replay) bool { return x.Counts.Queued < 3 })
	stop := func(id uuid.UUID) error {
		return r.do(api.ReplayCancel, func(tx pgx.Tx) error { return store.CancelReplay(r.ctx, tx, id) })
	}
	r.ok(stop(a.Id))
	got := r.await(a.Id, ended)
	if got.State != api.ReplayStateCancelled || got.Counts.Applied == 0 || got.Counts.Cancelled == 0 || got.Counts.Applied+got.Counts.Cancelled != 3 {
		t.Fatalf("got %s, %+v", got.State, got.Counts)
	}
	wantCode(t, stop(a.Id), apperr.CodeConflict)
	if open := len(r.failures(api.FailureFilterOpen)); open != got.Counts.Cancelled {
		t.Errorf("%d are open, but %d were cancelled", open, got.Counts.Cancelled)
	}
	// The other draft was made before, so what the first one fixed is left out.
	r.ok(r.start(b.Id))
	if rest := r.await(b.Id, ended); rest.Counts.Applied != got.Counts.Cancelled || rest.Counts.Cancelled != got.Counts.Applied {
		t.Errorf("the rest: %+v", rest.Counts)
	}
	wantCode(t, r.start(uuid.New()), apperr.CodeNotFound)
}

func TestCollectOddRecords(t *testing.T) {
	t.Parallel()
	r := newReplayTest(t)
	big := r.deadLetter(1, "price", "large")
	big.Value = []byte(strings.Repeat("x", store.MaxPayload+1))
	null := r.deadLetter(2, "price", "null")
	null.Value = nil
	other := r.deadLetter(3, "price", "of a version that this database does not know")
	for i := range other.Headers {
		if other.Headers[i].Key == "streamops-error-version" {
			other.Headers[i].Value = []byte(uuid.NewString())
		}
	}
	dlq := pipeline.DeadLetterTopic(r.slug)
	unknown := r.deadLetter(4, "price", "of an unknown replay", kgo.RecordHeader{Key: "streamops-replay-id", Value: []byte(uuid.NewString())}, kgo.RecordHeader{Key: "streamops-error-passed", Value: []byte("true")})
	produce(t, r.ctx, big, &kgo.Record{Topic: dlq, Value: []byte("not ours")}, null, other, unknown)
	r.ok(r.all.Collect(r.ctx, r.id, r.slug))
	all := r.failures(api.FailureFilterOpen)
	if len(all) != 3 {
		t.Fatalf("got %+v", all)
	}
	for _, f := range all {
		_, c, _, err := r.s.GetFailure(r.ctx, f.Id)
		r.ok(err)
		found, err := recovery.Content(r.ctx, r.kafka, store.Ref{Topic: f.SourceTopic, Partition: f.SourcePartition, Offset: f.SourceOffset}, &c)
		r.ok(err)
		if !found || (f.SourceOffset == 1) != (len(c.Payload) > store.MaxPayload) || (f.SourceOffset == 2) != (c.Size == nil) || string(c.Headers[0].Value) != "\x00\xff" {
			t.Errorf("event %d: found %v, %d bytes, headers %v", f.SourceOffset, found, len(c.Payload), c.Headers)
		}
	}
	// Pages neither repeat nor skip a row.
	first := must[[]api.Failure](t)(r.s.ListFailures(r.ctx, r.id, "", nil, nil, 2))
	rest := must[[]api.Failure](t)(r.s.ListFailures(r.ctx, r.id, "", nil, p(store.FailureCursor(first[1])), 2))
	if len(first) != 2 || len(rest) != 1 || rest[0].Id != all[2].Id {
		t.Errorf("pages %v and %v", first, rest)
	}
	_, err := r.s.ListFailures(r.ctx, r.id, "", nil, p("x"), 2)
	wantCode(t, err, apperr.CodeInvalid)

	discard := func(sel api.FailureSelection) error {
		return r.do(api.FailureDiscard, func(tx pgx.Tx) error {
			return store.Discard(r.ctx, tx, api.DiscardRequest{PipelineId: r.id, Selection: sel, Reason: "test data"})
		})
	}
	r.ok(discard(api.FailureSelection{Ids: &[]uuid.UUID{all[0].Id}}))
	wantCode(t, discard(api.FailureSelection{Ids: &[]uuid.UUID{all[0].Id}}), apperr.CodeConflict)
	if got := r.failures(api.FailureFilterDiscarded); len(got) != 1 || *got[0].DiscardReason != "test data" {
		t.Errorf("got %+v", got)
	}
	if got := must[api.Pipeline](t)(r.s.GetPipeline(r.ctx, r.id)); got.OpenFailures != 2 {
		t.Errorf("%d open failures", got.OpenFailures)
	}
}

// Every answer is checked against the contract that the console is built on.
func TestReplayAPI(t *testing.T) {
	t.Parallel()
	r := newReplayTest(t)
	r.fail(20) // the dry run reads {"a": n} and sets t to a
	bad := r.deadLetter(100, "price", "broken")
	bad.Value = []byte(`{"b":1}`)
	produce(t, r.ctx, bad)
	r.ok(r.all.Collect(r.ctx, r.id, r.slug))
	hub := stream.NewHub()
	t.Cleanup(hub.Close)
	spec := must[*openapi3.T](t)(openapi3.NewLoader().LoadFromFile("../../../spec/openapi.yaml"))
	srv := httptest.NewServer((&server.Server{Store: r.s, Kafka: r.kafka, Hub: hub, Worker: ops.NewWorker(r.s, hub.Publish, nil), AllowedHosts: []string{"127.0.0.1"}}).Handler())
	t.Cleanup(srv.Close)
	call := func(method, route, path, body string, want int, into any) {
		t.Helper()
		req := must[*http.Request](t)(http.NewRequestWithContext(r.ctx, method, srv.URL+"/api/v1"+path, strings.NewReader(body)))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", uuid.NewString())
		resp := must[*http.Response](t)(http.DefaultClient.Do(req))
		defer resp.Body.Close()
		raw := must[[]byte](t)(io.ReadAll(resp.Body))
		if resp.StatusCode != want {
			t.Fatalf("%s %s: status %d: %s", method, path, resp.StatusCode, raw)
		}
		var got any
		r.ok(json.Unmarshal(raw, &got))
		if want < 400 {
			if err := spec.Paths.Find(route).GetOperation(method).Responses.Status(want).Value.Content["application/json"].Schema.Value.VisitJSON(got); err != nil {
				t.Errorf("%s %s breaks the contract: %v", method, path, err)
			}
		}
		if into != nil {
			r.ok(json.Unmarshal(raw, into))
		}
	}
	pipe := "/pipelines/" + r.id.String()
	var groups api.FailureGroupList
	call("GET", "/pipelines/{id}/failure-groups", pipe+"/failure-groups", "", 200, &groups)
	var page api.FailureList
	call("GET", "/pipelines/{id}/failures", pipe+"/failures?limit=5&fingerprint="+groups.Items[1].Fingerprint, "", 200, &page)
	if len(groups.Items) != 2 || len(page.Items) != 5 || page.NextCursor == nil {
		t.Fatalf("got %+v, %+v", groups, page)
	}
	call("GET", "/pipelines/{id}/failures", pipe+"/failures?limit=5&cursor="+url.QueryEscape(*page.NextCursor), "", 200, nil)
	var detail api.FailureDetail
	call("GET", "/failures/{id}", "/failures/"+page.Items[0].Id.String(), "", 200, &detail)
	if detail.Payload == nil || !strings.HasPrefix(detail.Payload.Data, `{"a":`) || detail.PayloadState != api.Available || len(detail.Headers) != 1 {
		t.Errorf("got %+v", detail)
	}
	call("GET", "/failures/{id}", "/failures/"+uuid.NewString(), "", 404, nil)

	draft := func(version uuid.UUID, want int) (out api.Replay) {
		t.Helper()
		call("POST", "/replays", "/replays", fmt.Sprintf(`{"pipeline_id":%q,"target_version_id":%q,"selection":{}}`, r.id, version), want, &out)
		return out
	}
	d := draft(r.version(1).Id, 201)
	if p := d.Preflight; p.Selected != 21 || p.WouldPass != 20 || p.WouldFail != 1 || !p.SameVersionAsFailure || d.Counts.Queued != 20 || len(p.Failures) != 1 || p.Failures[0].NodeId != "price" || len(p.NotChecked) != 2 {
		t.Errorf("the dry run says %+v, %+v", d.Preflight, d.Counts)
	}
	renamed := r.version(1).Spec
	renamed.Nodes = slices.Clone(renamed.Nodes)
	renamed.Nodes[1].Id, renamed.Edges = "other", [][]string{{"in", "other"}, {"other", "store"}, {"other", "copy"}}
	r.ok(r.do(api.PipelineSave, func(tx pgx.Tx) error { return store.InsertVersion(r.ctx, tx, r.id, renamed, nil) }))
	draft(r.version(2).Id, 409)
	draft(uuid.New(), 404)
	var items, rest api.ReplayItemList
	call("GET", "/replays/{id}/items", "/replays/"+d.Id.String()+"/items?limit=15", "", 200, &items)
	call("GET", "/replays/{id}/items", "/replays/"+d.Id.String()+"/items?limit=15&cursor="+*items.NextCursor, "", 200, &rest)
	if len(rest.Items) != 5 || rest.NextCursor != nil || rest.Items[4].SourceOffset != 19 {
		t.Errorf("got %+v", rest)
	}
	call("POST", "/replays/{id}/start", "/replays/"+d.Id.String()+"/start", "{}", 202, nil)
	call("GET", "/pipelines/{id}/replays", pipe+"/replays", "", 200, nil)
	call("GET", "/pipelines/{id}/failures", pipe+"/failures", "", 200, nil)
	call("POST", "/replays/{id}/cancel", "/replays/"+d.Id.String()+"/cancel", "{}", 202, nil)
	call("GET", "/replays/{id}", "/replays/"+d.Id.String(), "", 200, nil)
	call("POST", "/failures/discard", "/failures/discard", fmt.Sprintf(`{"pipeline_id":%q,"selection":{},"reason":"test data"}`, r.id), 202, nil)
	draft(r.version(1).Id, 409) // nothing is left
	call("GET", "/pipelines/{id}/failures", pipe+"/failures?status=discarded", "", 200, nil)
}

func TestBlockingFailure(t *testing.T) {
	t.Parallel()
	r := newReplayTest(t)
	produce(t, r.ctx, &kgo.Record{Topic: r.topic, Value: []byte(`{"a":1}`)})
	ctx, cancel := context.WithCancel(r.ctx)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer cancel()
	wg.Go(func() { r.all.Run(ctx) })
	event, at := flink.BlockingEvent{Node: "price", Topic: r.topic, Offset: 0, Class: "expression", Message: "no such key"}, time.Now()
	for range 2 { // the reconciler sees the same exception many times
		r.ok(r.all.Blocked(r.ctx, *r.work().Active, event, at))
	}
	r.ok(r.all.Blocked(r.ctx, *r.work().Active, event, at.Add(time.Second)))
	open := r.failures(api.FailureFilterOpen)
	if len(open) != 1 || open[0].Disposition != api.Blocking || open[0].FailureCount != 2 {
		t.Fatalf("got %+v", open)
	}
	_, err := r.s.SelectFailures(r.ctx, must[api.Pipeline](t)(r.s.GetPipeline(r.ctx, r.id)), api.FailureSelection{Ids: &[]uuid.UUID{open[0].Id}}, nil)
	wantCode(t, err, apperr.CodeConflict)
	// A fixed version gets past it.
	time.Sleep(1500 * time.Millisecond)
	if len(r.failures(api.FailureFilterOpen)) != 1 {
		t.Fatal("it was resolved while the pipeline is still stuck")
	}
	r.ok(r.kafka.Commit(r.ctx, pipeline.Group(r.slug), r.topic, kafka.Offsets{0: 1}))
	for len(r.failures(api.FailureFilterResolved)) != 1 {
		time.Sleep(100 * time.Millisecond)
	}
}
