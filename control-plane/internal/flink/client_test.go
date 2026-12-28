package flink

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
)

// serve answers like Flink 2.2.2 did when these were recorded.
func serve(t *testing.T, answers map[string]string) (*Client, *[]string) {
	t.Helper()
	var bodies []string
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b := new(strings.Builder)
		_ = json.NewEncoder(b).Encode(r.URL.RawQuery)
		var body any
		if json.NewDecoder(r.Body).Decode(&body) == nil {
			_ = json.NewEncoder(b).Encode(body)
		}
		bodies = append(bodies, b.String())
		a, ok := answers[r.Method+" "+r.URL.Path]
		if !ok {
			w.WriteHeader(404)
			a = `{"errors":["org.apache.flink.runtime.rest.NotFoundException: Job not found"]}`
		}
		if status, rest, found := strings.Cut(a, "|"); found {
			w.WriteHeader(map[string]int{"500": 500, "503": 503}[status])
			a = rest
		}
		_, _ = w.Write([]byte(a))
	}))
	t.Cleanup(s.Close)
	return New(s.URL + "/"), &bodies
}

const refused = `500|{"errors":["org.apache.flink.runtime.rest.handler.RestHandlerException: Could not execute application.\n\tat x\nCaused by: java.util.concurrent.CompletionException: outer\n\t... 2 more\nCaused by: org.apache.flink.runtime.client.DuplicateJobSubmissionException: Job has already been submitted.\n\tat y"]}`

func TestSubmit(t *testing.T) {
	c, bodies := serve(t, map[string]string{"GET /jars": `{"files":[{"id":"other.jar"},{"id":"streamops_runner.jar","name":"runner.jar"}]}`, "POST /jars/streamops_runner.jar/run": `{"jobid":"a"}`})
	if err := c.Submit(t.Context(), "abc", "arg", "file:/s"); err != nil {
		t.Fatal(err)
	}
	if sent := (*bodies)[1]; !strings.Contains(sent, `"jobId":"abc"`) || !strings.Contains(sent, `"savepointPath":"file:/s"`) || !strings.Contains(sent, `"allowNonRestoredState":true`) {
		t.Errorf("sent %s", sent)
	}
	c, _ = serve(t, map[string]string{"GET /jars": `{"files":[{"id":"streamops_runner.jar"}]}`, "POST /jars/streamops_runner.jar/run": refused})
	var r *Rejected
	if err := c.Submit(t.Context(), "abc", "arg", ""); !errors.As(err, &r) || r.Message != "DuplicateJobSubmissionException: Job has already been submitted." {
		t.Errorf("got %v", err)
	}
	c, _ = serve(t, map[string]string{"GET /jars": `{"files":[]}`})
	if err := c.Submit(t.Context(), "abc", "arg", ""); apperr.From(err).Code != apperr.CodeUnavailable {
		t.Errorf("a cluster without the runner gave %v", err)
	}
}

func TestDownIsNotTheSameAsNotFound(t *testing.T) {
	c, _ := serve(t, map[string]string{"GET /jobs/a": `503|{"errors":["Service temporarily unavailable due to an ongoing leader election. Please refresh."]}`, "GET /jobs/b": `500|<html>`})
	for _, id := range []string{"a", "b"} {
		if _, err := c.Job(t.Context(), id); apperr.From(err).Code != apperr.CodeUnavailable {
			t.Errorf("%s: %v", id, err)
		}
	}
	if _, err := c.Job(t.Context(), "c"); !errors.Is(err, ErrNotFound) {
		t.Errorf("got %v", err)
	}
	if _, err := New("http://127.0.0.1:1").Job(t.Context(), "a"); apperr.From(err).Code != apperr.CodeUnavailable {
		t.Errorf("got %v", err)
	}
}

func TestJobHealth(t *testing.T) {
	c, _ := serve(t, map[string]string{
		"GET /jobs/up":      `{"jid":"up","state":"RUNNING","start-time":5,"vertices":[{"id":"v","name":"Source: a -> b","parallelism":2,"status":"RUNNING","duration":9000},{"status":"RUNNING","duration":7000}]}`,
		"GET /jobs/partial": `{"state":"RUNNING","vertices":[{"status":"RUNNING","duration":9000},{"status":"SCHEDULED"}]}`,
		"GET /jobs/empty":   `{"state":"INITIALIZING","vertices":[]}`,
	})
	for id, want := range map[string]time.Duration{"up": 7 * time.Second, "partial": 0, "empty": 0} {
		j, err := c.Job(t.Context(), id)
		if err != nil || j.Healthy() != (want > 0) || j.Uptime() != want {
			t.Errorf("%s: healthy %v, uptime %v, %v", id, j.Healthy(), j.Uptime(), err)
		}
	}
}

func TestSavepoint(t *testing.T) {
	c, _ := serve(t, map[string]string{
		"GET /jobs/j/savepoints/done":   `{"status":{"id":"COMPLETED"},"operation":{"location":"file:/flink-data/savepoints/savepoint-2d1461-a172e63faaf1"}}`,
		"GET /jobs/j/savepoints/busy":   `{"status":{"id":"IN_PROGRESS"},"operation":null}`,
		"GET /jobs/j/savepoints/failed": `{"status":{"id":"COMPLETED"},"operation":{"failure-cause":{"class":"x","stack-trace":"a.b.CheckpointException: Task has failed.\n\tat z"}}}`,
	})
	if loc, done, err := c.Savepoint(t.Context(), "j", "done"); loc == "" || !done || err != nil {
		t.Errorf("done: %q %v %v", loc, done, err)
	}
	if _, done, err := c.Savepoint(t.Context(), "j", "busy"); done || err != nil {
		t.Errorf("busy: %v %v", done, err)
	}
	if _, _, err := c.Savepoint(t.Context(), "j", "failed"); err == nil || err.Error() != "CheckpointException: Task has failed." {
		t.Errorf("failed: %v", err)
	}
	if _, _, err := c.Savepoint(t.Context(), "j", "none"); !errors.Is(err, ErrNotFound) {
		t.Errorf("none: %v", err)
	}
}

func TestNewestSnapshot(t *testing.T) {
	cp, sp := &Checkpoint{ID: 4}, &Checkpoint{ID: 5, Savepoint: true}
	var c Checkpoints
	if c.Newest() != nil {
		t.Error("nothing yet")
	}
	c.Latest.Completed = cp
	if c.Newest() != cp {
		t.Error("want the checkpoint")
	}
	c.Latest.Savepoint = sp
	if c.Newest() != sp {
		t.Error("want the newer savepoint")
	}
	c.Latest.Completed = &Checkpoint{ID: 6}
	if c.Newest().ID != 6 {
		t.Error("want the newer checkpoint")
	}
}

func TestBlockingEvent(t *testing.T) {
	trace := "java.lang.RuntimeException: streamops-blocking-event {\"node\":\"price\",\"event_id\":\"e1\",\"topic\":\"orders\",\"partition\":2,\"offset\":7,\"error_class\":\"expression_error\",\"message\":\"no such key: \\\"discount\\\"\"}\n\tat io.streamops.runner.Failure.stop(Failure.java:58)"
	b, ok := Blocking(trace)
	if !ok || b.Node != "price" || b.EventID != "e1" || b.Partition != 2 || b.Offset != 7 || b.Class != "expression_error" {
		t.Errorf("got %+v", b)
	}
	if got := Explain(trace); got != `Node price stopped on the event at orders:2:7: no such key: "discount"` {
		t.Errorf("got %s", got)
	}
	if _, ok := Blocking("java.lang.RuntimeException: streamops-blocking-event"); ok {
		t.Error("cut off")
	}
	if got := RootCause(strings.Repeat("é", 2000)); len(got) > 1010 || strings.Contains(got, "\uFFFD") {
		t.Errorf("%d bytes", len(got))
	}
}

// Flink 2.2 gives an empty list when any requested metric does not exist.
func TestSumLeavesOutUnknownMetrics(t *testing.T) {
	has := map[string]float64{"check.numRecordsIn": 5, "check.failed": 2}
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		out := []map[string]any{}
		get := r.URL.Query().Get("get")
		if get == "" {
			for id := range has {
				out = append(out, map[string]any{"id": id})
			}
		}
		for _, id := range strings.Split(get, ",") {
			if v, ok := has[id]; ok {
				out = append(out, map[string]any{"id": id, "sum": v})
			} else if get != "" {
				out = []map[string]any{}
				break
			}
		}
		_ = json.NewEncoder(w).Encode(out)
	}))
	defer s.Close()
	got, err := New(s.URL).Sum(t.Context(), "j", "v", []string{"check.numRecordsIn", "check.written", "check.failed"})
	if err != nil || len(got) != 2 || got["check.numRecordsIn"] != 5 || got["check.failed"] != 2 {
		t.Errorf("got %v, %v", got, err)
	}
	if got, err := New(s.URL).Sum(t.Context(), "j", "v", []string{"other"}); err != nil || len(got) != 0 {
		t.Errorf("got %v, %v", got, err)
	}
}

func TestExplainSaysWhatToDoWithoutSlots(t *testing.T) {
	trace := "org.apache.flink.runtime.JobException: Recovery is suppressed\nCaused by: org.apache.flink.runtime.jobmanager.scheduler.NoResourceAvailableException: Could not acquire the minimum required resources."
	if got := Explain(trace); !strings.Contains(got, "no free task slots") {
		t.Error(got)
	}
}
