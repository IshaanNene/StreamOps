package server

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/getkin/kin-openapi/openapi3"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/assistant"
	"github.com/IshaanNene/StreamOps/control-plane/internal/flink"
	"github.com/IshaanNene/StreamOps/control-plane/internal/generators"
	"github.com/IshaanNene/StreamOps/control-plane/internal/kafka"
	"github.com/IshaanNene/StreamOps/control-plane/internal/monitor"
	"github.com/IshaanNene/StreamOps/control-plane/internal/ops"
	"github.com/IshaanNene/StreamOps/control-plane/internal/reconcile"
	"github.com/IshaanNene/StreamOps/control-plane/internal/sinkdb"
	"github.com/IshaanNene/StreamOps/control-plane/internal/store"
	"github.com/IshaanNene/StreamOps/control-plane/internal/stream"
)

type harness struct {
	*httptest.Server
	kafka *kfake.Cluster
	hub   *stream.Hub
	spec  *openapi3.T
}

// start serves the API with a real Kafka protocol and no PostgreSQL, which is
// also how it has to behave while PostgreSQL is down.
func start(t *testing.T) *harness {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(2, "orders"))
	must(err)
	t.Cleanup(cluster.Close)
	kc, err := kafka.New(cluster.ListenAddrs())
	must(err)
	t.Cleanup(kc.Close)
	db, err := store.Open("postgres://nobody@127.0.0.1:1/none")
	must(err)
	t.Cleanup(db.Close)
	hub := stream.NewHub()
	t.Cleanup(hub.Close)
	mon := monitor.New([]monitor.Probe{{Name: api.Kafka, Check: kc.Ping}, {Name: api.Postgres, Check: db.Ping}}, kc.Sample,
		func(ctx context.Context, n int) ([]api.GeneratorRun, error) { return db.ListRuns(ctx, nil, n) }, hub.Publish)
	chat, err := assistant.New(assistant.Config{Provider: "off"}, nil)
	must(err)
	s := &Server{Store: db, Kafka: kc, Monitor: mon, Hub: hub, Assistant: chat, AllowedHosts: []string{"127.0.0.1"},
		Generators: generators.New(db, generators.NewClient("http://127.0.0.1:1"), kc, hub.Publish),
		Worker:     ops.NewWorker(db, hub.Publish, nil),
		Flink:      flink.New("http://127.0.0.1:1"), Sink: sinkdb.New("postgres://nobody@127.0.0.1:1/none", ""),
		Reconciler: reconcile.New(db, flink.New("http://127.0.0.1:1"), kc, hub.Publish)}
	spec, err := openapi3.NewLoader().LoadFromFile("../../../spec/openapi.yaml")
	must(err)
	must(spec.Validate(t.Context()))
	h := &harness{httptest.NewServer(s.Handler()), cluster, hub, spec}
	t.Cleanup(h.Close)
	return h
}

// call checks the answer against the contract that the console is built on.
func (h *harness) call(t *testing.T, method, route, path, body string) (int, map[string]any) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, h.URL+"/api/v1"+path, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", "contract-test")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var got map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("%s %s: status %d, body is not JSON: %v", method, path, resp.StatusCode, err)
	}
	responses := h.spec.Paths.Find(route).GetOperation(method).Responses
	want := responses.Status(resp.StatusCode)
	if want == nil {
		want = responses.Default()
	}
	if want == nil {
		t.Fatalf("%s %s: status %d is not in the contract", method, path, resp.StatusCode)
	}
	media := want.Value.Content[strings.Split(resp.Header.Get("Content-Type"), ";")[0]]
	if media == nil {
		t.Fatalf("%s %s: %s is not in the contract for status %d", method, path, resp.Header.Get("Content-Type"), resp.StatusCode)
	}
	if err := media.Schema.Value.VisitJSON(got); err != nil {
		t.Errorf("%s %s breaks the contract: %v", method, path, err)
	}
	return resp.StatusCode, got
}

func TestAnswersMatchTheContract(t *testing.T) {
	h := start(t)
	cl, err := kgo.NewClient(kgo.SeedBrokers(h.kafka.ListenAddrs()...))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.ProduceSync(t.Context(),
		&kgo.Record{Topic: "orders", Key: []byte("k"), Value: []byte(`{"a":1}`), Headers: []kgo.RecordHeader{{Key: "h"}}},
		&kgo.Record{Topic: "orders", Value: []byte{0xff}},
		&kgo.Record{Topic: "orders"}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	var offsets kadm.Offsets
	offsets.AddOffset("orders", 0, 0, -1)
	if err := kadm.NewClient(cl).CommitAllOffsets(t.Context(), "billing", offsets); err != nil {
		t.Fatal(err)
	}

	const messages = "/kafka/topics/{topic}/messages"
	const id = "0190a5b0-0000-7000-8000-000000000000"
	const spec = `{"apiVersion":"streamops/v1","parallelism":1,"checkpointIntervalMs":1000,"nodes":[
		{"id":"in","kind":"source.kafka","config":{"topic":"orders","startFrom":"latest"}},
		{"id":"add","kind":"map","config":{"set":{"b":"event.a + 1"}}},
		{"id":"out","kind":"sink.kafka","config":{"topic":"copy"}}],"edges":[["in","add"],["add","out"]]}`
	const broken = `{"apiVersion":"streamops/v1","parallelism":1,"checkpointIntervalMs":1000,"nodes":[{"id":"in","kind":"map","config":{}}],"edges":[]}`
	for _, x := range []struct {
		method, route, path, body string
		status                    int
		code, field               string
	}{
		{"GET", "/overview", "/overview", "", 200, "", ""},
		{"GET", "/assistant", "/assistant", "", 200, "", ""},
		{"GET", "/kafka/topics", "/kafka/topics?include_internal=true", "", 200, "", ""},
		{"GET", "/kafka/topics", "/kafka/topics?include_internal=maybe", "", 400, "invalid_request", "include_internal"},
		{"GET", "/kafka/topics/{topic}", "/kafka/topics/orders", "", 200, "", ""},
		{"GET", "/kafka/topics/{topic}", "/kafka/topics/missing", "", 404, "not_found", ""},
		{"GET", messages, "/kafka/topics/orders/messages", "", 200, "", ""},
		{"GET", messages, "/kafka/topics/orders/messages?partition=0&offset=0&limit=1&max_value_bytes=0", "", 200, "", ""},
		{"GET", messages, "/kafka/topics/orders/messages?contains=nothing", "", 200, "", ""},
		{"GET", messages, "/kafka/topics/missing/messages", "", 404, "not_found", ""},
		{"GET", messages, "/kafka/topics/orders/messages?partition=9", "", 404, "not_found", ""},
		{"GET", messages, "/kafka/topics/orders/messages?limit=0", "", 400, "invalid_request", "limit"},
		{"GET", messages, "/kafka/topics/orders/messages?limit=201", "", 400, "invalid_request", "limit"},
		{"GET", messages, "/kafka/topics/orders/messages?limit=ten", "", 400, "invalid_request", "limit"},
		{"GET", messages, "/kafka/topics/orders/messages?offset=1", "", 400, "invalid_request", "partition"},
		{"GET", messages, "/kafka/topics/orders/messages?partition=-1", "", 400, "invalid_request", "partition"},
		{"GET", messages, "/kafka/topics/orders/messages?partition=0&offset=-1", "", 400, "invalid_request", "offset"},
		{"GET", messages, "/kafka/topics/orders/messages?partition=0&offset=1&timestamp=2026-01-01T00:00:00Z", "", 400, "invalid_request", "offset"},
		{"GET", messages, "/kafka/topics/orders/messages?contains=" + strings.Repeat("x", 201), "", 400, "invalid_request", "contains"},
		{"GET", "/kafka/groups", "/kafka/groups", "", 200, "", ""},
		{"GET", "/kafka/groups/{group}", "/kafka/groups/billing", "", 200, "", ""},
		{"GET", "/kafka/groups/{group}", "/kafka/groups/missing", "", 404, "not_found", ""},

		// Input is checked before the database is needed.
		{"POST", "/kafka/topics", "/kafka/topics", `{"name":"a b","partitions":1}`, 400, "invalid_request", "name"},
		{"POST", "/kafka/topics", "/kafka/topics", `{"name":"__x","partitions":1}`, 400, "invalid_request", "name"},
		{"POST", "/kafka/topics", "/kafka/topics", `{"name":"..","partitions":1}`, 400, "invalid_request", "name"},
		{"POST", "/kafka/topics", "/kafka/topics", `{"name":"x","partitions":0}`, 400, "invalid_request", "partitions"},
		{"POST", "/kafka/topics", "/kafka/topics", `{"name":"x","partitions":"four"}`, 400, "invalid_request", "partitions"},
		{"POST", "/kafka/topics", "/kafka/topics", `{"name":"x","partitions":1,"retention_ms":1}`, 400, "invalid_request", "retention_ms"},
		{"POST", "/kafka/topics", "/kafka/topics", `{"name":"x","partitions":1,"typo":1}`, 400, "invalid_request", ""},
		{"POST", "/kafka/topics", "/kafka/topics", `{"name":"x","partitions":1}{}`, 400, "invalid_request", ""},
		{"POST", "/kafka/topics", "/kafka/topics", `{"name":`, 400, "invalid_request", ""},
		{"POST", "/generators", "/generators", `{"topic":"x","count":0,"rate_per_second":1}`, 400, "invalid_request", "count"},
		{"POST", "/generators", "/generators", `{"topic":"x","count":1,"rate_per_second":20001}`, 400, "invalid_request", "rate_per_second"},
		{"POST", "/generators", "/generators", `{"topic":"x","count":1,"rate_per_second":1,"malformed_ratio":1.5}`, 400, "invalid_request", "malformed_ratio"},
		{"POST", "/generators", "/generators", `{"topic":"x","count":1,"rate_per_second":1,"seed":9007199254740992}`, 400, "invalid_request", "seed"},
		{"GET", "/generators/{id}", "/generators/not-a-uuid", "", 400, "invalid_request", "id"},

		{"POST", "/pipelines", "/pipelines", `{"name":" ","slug":"abc","spec":` + spec + `}`, 400, "invalid_request", "name"},
		{"POST", "/pipelines", "/pipelines", `{"name":"x","slug":"A b","spec":` + spec + `}`, 400, "invalid_request", "slug"},
		{"POST", "/pipelines", "/pipelines", `{"name":"x","slug":"abc","spec":` + broken + `}`, 422, "invalid_pipeline", ""},
		{"POST", "/pipelines", "/pipelines", `{"name":"x","slug":"abc","spec":{"nodes":"none"}}`, 400, "invalid_request", "spec.nodes"},
		{"POST", "/pipelines/{id}/versions", "/pipelines/" + id + "/versions", `{"spec":` + broken + `}`, 422, "invalid_pipeline", ""},
		{"POST", "/pipelines/{id}/versions", "/pipelines/" + id + "/versions", `{"note":"` + strings.Repeat("é", 501) + `","spec":` + spec + `}`, 400, "invalid_request", "note"},
		// A service that is down makes a check incomplete, not impossible.
		{"POST", "/pipelines/validate", "/pipelines/validate", spec, 200, "", ""},
		{"POST", "/pipelines/validate", "/pipelines/validate", broken, 200, "", ""},
		{"POST", "/pipelines/preview", "/pipelines/preview", spec, 200, "", ""},
		{"POST", "/pipelines/preview", "/pipelines/preview", broken, 422, "invalid_pipeline", ""},
		{"POST", "/pipelines/preview", "/pipelines/preview", strings.ReplaceAll(spec, "\"orders\"", "\"missing\""), 404, "not_found", ""},
		{"GET", "/sinks/postgres/tables", "/sinks/postgres/tables", "", 503, "upstream_unavailable", ""},

		{"GET", "/pipelines/{id}/failures", "/pipelines/" + id + "/failures?limit=0", "", 400, "invalid_request", "limit"},
		{"GET", "/pipelines/{id}/failures", "/pipelines/" + id + "/failures?status=lost", "", 400, "invalid_request", "status"},
		{"GET", "/pipelines/{id}/replays", "/pipelines/" + id + "/replays?cursor=x", "", 400, "invalid_request", "cursor"},
		{"GET", "/replays/{id}/items", "/replays/" + id + "/items?state=lost", "", 400, "invalid_request", "state"},
		{"GET", "/replays/{id}/items", "/replays/" + id + "/items?cursor=x", "", 400, "invalid_request", "cursor"},
		{"POST", "/failures/discard", "/failures/discard", `{"pipeline_id":"` + id + `","selection":{},"reason":" "}`, 400, "invalid_request", "reason"},
		{"POST", "/replays", "/replays", `{"pipeline_id":"` + id + `","target_version_id":"` + id + `","selection":{},"rate_per_second":0}`, 400, "invalid_request", "rate_per_second"},
		{"POST", "/replays", "/replays", `{"pipeline_id":"` + id + `","target_version_id":"` + id + `","selection":{"status":"lost"}}`, 400, "invalid_request", "selection.status"},

		// Valid requests that need PostgreSQL, which is down.
		{"GET", "/pipelines/{id}/failure-groups", "/pipelines/" + id + "/failure-groups", "", 503, "upstream_unavailable", ""},
		{"GET", "/pipelines/{id}/failures", "/pipelines/" + id + "/failures", "", 503, "upstream_unavailable", ""},
		{"GET", "/pipelines/{id}/replays", "/pipelines/" + id + "/replays", "", 503, "upstream_unavailable", ""},
		{"GET", "/failures/{id}", "/failures/" + id, "", 503, "upstream_unavailable", ""},
		{"GET", "/replays/{id}", "/replays/" + id, "", 503, "upstream_unavailable", ""},
		{"GET", "/replays/{id}/items", "/replays/" + id + "/items", "", 503, "upstream_unavailable", ""},
		{"POST", "/failures/discard", "/failures/discard", `{"pipeline_id":"` + id + `","selection":{},"reason":"test data"}`, 503, "upstream_unavailable", ""},
		{"POST", "/replays", "/replays", `{"pipeline_id":"` + id + `","target_version_id":"` + id + `","selection":{}}`, 503, "upstream_unavailable", ""},
		{"POST", "/replays/{id}/start", "/replays/" + id + "/start", "{}", 503, "upstream_unavailable", ""},
		{"POST", "/replays/{id}/cancel", "/replays/" + id + "/cancel", "{}", 503, "upstream_unavailable", ""},
		{"GET", "/pipelines", "/pipelines", "", 503, "upstream_unavailable", ""},
		{"GET", "/pipelines/{id}", "/pipelines/" + id, "", 503, "upstream_unavailable", ""},
		{"GET", "/pipelines/{id}/job", "/pipelines/" + id + "/job", "", 503, "upstream_unavailable", ""},
		{"POST", "/pipelines", "/pipelines", `{"name":"x","slug":"abc","spec":` + spec + `}`, 503, "upstream_unavailable", ""},
		{"POST", "/pipelines/{id}/versions", "/pipelines/" + id + "/versions", `{"spec":` + spec + `}`, 503, "upstream_unavailable", ""},
		{"POST", "/pipelines/{id}/deploy", "/pipelines/" + id + "/deploy", `{"version_id":"` + id + `"}`, 503, "upstream_unavailable", ""},
		{"POST", "/pipelines/{id}/stop", "/pipelines/" + id + "/stop", "{}", 503, "upstream_unavailable", ""},
		{"POST", "/pipelines/{id}/restart", "/pipelines/" + id + "/restart", "{}", 503, "upstream_unavailable", ""},
		{"POST", "/kafka/topics", "/kafka/topics", `{"name":"x","partitions":1}`, 503, "upstream_unavailable", ""},
		{"POST", "/generators", "/generators", `{"topic":"x","count":1,"rate_per_second":1,"seed":9007199254740991}`, 503, "upstream_unavailable", ""},
		{"GET", "/generators", "/generators", "", 503, "upstream_unavailable", ""},
		{"GET", "/generators/{id}", "/generators/" + id, "", 503, "upstream_unavailable", ""},
		{"POST", "/generators/{id}/stop", "/generators/" + id + "/stop", "{}", 503, "upstream_unavailable", ""},
		{"GET", "/operations/{id}", "/operations/" + id, "", 503, "upstream_unavailable", ""},
	} {
		name := x.method + " " + x.path + " " + x.body
		if len(name) > 90 {
			name = name[:90]
		}
		t.Run(name, func(t *testing.T) {
			status, got := h.call(t, x.method, x.route, x.path, x.body)
			if status != x.status {
				t.Fatalf("status %d, want %d: %v", status, x.status, got)
			}
			if x.code != "" && got["code"] != x.code {
				t.Errorf("code %v, want %s", got["code"], x.code)
			}
			if field, _ := got["field"].(string); field != x.field {
				t.Errorf("field %q, want %q", field, x.field)
			}
		})
	}
}

func TestWritesNeedAnIdempotencyKey(t *testing.T) {
	h := start(t)
	for _, key := range []string{"", "short", strings.Repeat("x", 129)} {
		req, _ := http.NewRequestWithContext(t.Context(), "POST", h.URL+"/api/v1/kafka/topics", strings.NewReader(`{"name":"x","partitions":1}`))
		req.Header.Set("Content-Type", "application/json")
		if key != "" {
			req.Header.Set("Idempotency-Key", key)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 400 {
			t.Errorf("key of %d characters: status %d", len(key), resp.StatusCode)
		}
	}
}

func TestEventStream(t *testing.T) {
	h := start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", h.URL+"/api/v1/events/stream", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content type %s", ct)
	}
	lines := bufio.NewScanner(resp.Body)
	next := func() string {
		for lines.Scan() {
			if name, ok := strings.CutPrefix(lines.Text(), "event: "); ok {
				return name
			}
		}
		return "end"
	}
	if got := next(); got != "overview" {
		t.Fatalf("first event is %s: a new page would stay empty", got)
	}
	h.hub.Publish("generator", map[string]int{"n": 1})
	if got := next(); got != "generator" {
		t.Errorf("got %s", got)
	}
	h.hub.Close() // shutdown must not wait for open pages
	if got := next(); got != "end" {
		t.Errorf("got %s after shutdown", got)
	}
}

func TestPanicBecomesAProblem(t *testing.T) {
	w := httptest.NewRecorder()
	recoverPanics(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { panic("secret detail") })).
		ServeHTTP(w, httptest.NewRequest("GET", "/", nil))
	if w.Code != 500 || strings.Contains(w.Body.String(), "secret") {
		t.Errorf("status %d: %s", w.Code, w.Body)
	}
}

// Kafka going away must turn into a quick, explained error.
func TestKafkaGoesDown(t *testing.T) {
	h := start(t)
	if status, _ := h.call(t, "GET", "/kafka/topics", "/kafka/topics", ""); status != 200 {
		t.Fatalf("status %d while Kafka is up", status)
	}
	h.kafka.Close()
	began := time.Now()
	status, got := h.call(t, "GET", "/kafka/topics", "/kafka/topics", "")
	if status != 503 || got["service"] != "kafka" {
		t.Errorf("status %d: %v", status, got)
	}
	if d := time.Since(began); d > 10*time.Second {
		t.Errorf("took %s", d)
	}
}
