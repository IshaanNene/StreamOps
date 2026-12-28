// Package flink talks to the REST API of a Flink session cluster.
package flink

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
)

const service = "flink"

// ErrNotFound means Flink answered and does not know the job or trigger.
var ErrNotFound = errors.New("flink does not know it")

// Rejected is Flink's own refusal, as opposed to Flink being unreachable.
type Rejected struct {
	Status  int
	Message string
}

func (e *Rejected) Error() string { return e.Message }

type Client struct {
	base string
	http *http.Client
}

func New(base string) *Client {
	return &Client{strings.TrimRight(base, "/"), &http.Client{Timeout: 15 * time.Second}}
}

func (c *Client) call(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return apperr.Unavailable(service, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 16<<20))
	if err != nil {
		return apperr.Unavailable(service, err)
	}
	if resp.StatusCode >= 300 {
		var e struct{ Errors []string }
		_ = json.Unmarshal(data, &e)
		text := strings.Join(e.Errors, "\n")
		switch {
		case resp.StatusCode == http.StatusNotFound:
			return ErrNotFound
		case len(e.Errors) == 0 || resp.StatusCode == http.StatusServiceUnavailable:
			// The JobManager is starting or has lost its leader.
			return apperr.Unavailable(service, fmt.Errorf("status %d", resp.StatusCode))
		}
		return &Rejected{resp.StatusCode, RootCause(text)}
	}
	if out == nil {
		return nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		return apperr.Unavailable(service, fmt.Errorf("unexpected answer: %w", err))
	}
	return nil
}

// RootCause finds the line of a Java stack trace that says what went wrong.
func RootCause(trace string) string {
	first, cause := "", ""
	for line := range strings.Lines(trace) {
		line = strings.TrimSpace(line)
		if first == "" {
			first = line
		}
		if c, ok := strings.CutPrefix(line, "Caused by: "); ok {
			cause = c
		}
	}
	if cause == "" {
		cause = first
	}
	// "org.postgresql.util.PSQLException: ERROR: ..." reads better without the package.
	if class, message, ok := strings.Cut(cause, ": "); ok && !strings.Contains(class, " ") {
		class = class[strings.LastIndex(class, ".")+1:]
		cause = class + ": " + message
	}
	if len(cause) > 1000 {
		cause = strings.ToValidUTF8(cause[:1000], "") + "…"
	}
	return cause
}

type Overview struct {
	Version      string `json:"flink-version"`
	TaskManagers int    `json:"taskmanagers"`
	Slots        int    `json:"slots-total"`
	FreeSlots    int    `json:"slots-available"`
}

func (c *Client) Overview(ctx context.Context) (Overview, error) {
	var o Overview
	return o, c.call(ctx, "GET", "/overview", nil, &o)
}

// Ping also fails when no worker is registered, because no job can run then.
func (c *Client) Ping(ctx context.Context) (string, error) {
	o, err := c.Overview(ctx)
	if err == nil && o.TaskManagers == 0 {
		err = apperr.Unavailable(service, errors.New("no TaskManager is connected"))
	}
	return o.Version, err
}

// Submit starts the runner under a job ID chosen by the caller. Flink refuses a
// second job with the same ID, so it is safe to repeat.
func (c *Client) Submit(ctx context.Context, jobID, arg, snapshot string) error {
	var jars struct{ Files []struct{ ID, Name string } }
	if err := c.call(ctx, "GET", "/jars", nil, &jars); err != nil {
		return err
	}
	i := slices.IndexFunc(jars.Files, func(f struct{ ID, Name string }) bool { return strings.HasSuffix(f.ID, "_runner.jar") })
	if i < 0 {
		return apperr.Unavailable(service, errors.New("the runner is not installed in this Flink cluster"))
	}
	req := map[string]any{"jobId": jobID, "programArgsList": []string{arg}, "entryClass": "io.streamops.runner.Main"}
	if snapshot != "" {
		// The control plane has already checked what a changed graph leaves behind.
		req["savepointPath"], req["allowNonRestoredState"] = snapshot, true
	}
	return c.call(ctx, "POST", "/jars/"+url.PathEscape(jars.Files[i].ID)+"/run", req, nil)
}

type Vertex struct {
	ID          string
	Name        string
	Parallelism int
	Status      string
	Duration    int64 // milliseconds since it last started
}

type Job struct {
	ID         string `json:"jid"`
	State      string
	StartTime  int64 `json:"start-time"`
	Vertices   []Vertex
	Timestamps map[string]int64
}

// Ended is true once Flink will do nothing more with the job.
func (j Job) Ended() bool {
	return j.State == "FAILED" || j.State == "CANCELED" || j.State == "FINISHED"
}

// Healthy is true when every task is running, not just the job.
func (j Job) Healthy() bool {
	return j.State == "RUNNING" && len(j.Vertices) > 0 && !slices.ContainsFunc(j.Vertices, func(v Vertex) bool { return v.Status != "RUNNING" })
}

// Uptime is how long every task has been running without a break.
func (j Job) Uptime() time.Duration {
	if !j.Healthy() {
		return 0
	}
	least := j.Vertices[0].Duration
	for _, v := range j.Vertices {
		least = min(least, v.Duration)
	}
	return time.Duration(least) * time.Millisecond
}

func (c *Client) Job(ctx context.Context, id string) (Job, error) {
	var j Job
	return j, c.call(ctx, "GET", "/jobs/"+id, nil, &j)
}

func (c *Client) Cancel(ctx context.Context, id string) error {
	return c.call(ctx, "PATCH", "/jobs/"+id+"?mode=cancel", nil, nil)
}

// StopWithSavepoint asks for a savepoint and then the end of the job. Repeating
// it with the same trigger does not take a second one.
func (c *Client) StopWithSavepoint(ctx context.Context, id, trigger string) error {
	return c.call(ctx, "POST", "/jobs/"+id+"/stop", map[string]any{"drain": false, "triggerId": trigger}, nil)
}

// Savepoint reports on a trigger. done is false while it is being written.
func (c *Client) Savepoint(ctx context.Context, id, trigger string) (location string, done bool, err error) {
	var s struct {
		Status    struct{ ID string }
		Operation struct {
			Location string
			Failure  *struct {
				Trace string `json:"stack-trace"`
				Class string
			} `json:"failure-cause"`
		}
	}
	if err := c.call(ctx, "GET", "/jobs/"+id+"/savepoints/"+trigger, nil, &s); err != nil {
		return "", false, err
	}
	if s.Status.ID != "COMPLETED" {
		return "", false, nil
	}
	if f := s.Operation.Failure; f != nil {
		text := f.Trace
		if text == "" {
			text = f.Class
		}
		return "", true, &Rejected{http.StatusInternalServerError, RootCause(text)}
	}
	return s.Operation.Location, true, nil
}

type Checkpoint struct {
	ID        int64
	Savepoint bool   `json:"is_savepoint"`
	Triggered int64  `json:"trigger_timestamp"`
	Duration  int64  `json:"end_to_end_duration"`
	Size      int64  `json:"state_size"`
	Path      string `json:"external_path"`
	Failure   string `json:"failure_message"`
}

type Checkpoints struct {
	Counts struct{ Completed, Failed int64 }
	Latest struct{ Completed, Savepoint, Failed *Checkpoint }
}

// Newest is the latest snapshot of either kind, or nil.
func (c Checkpoints) Newest() *Checkpoint {
	if s := c.Latest.Savepoint; s != nil && (c.Latest.Completed == nil || s.ID > c.Latest.Completed.ID) {
		return s
	}
	return c.Latest.Completed
}

func (c *Client) Checkpoints(ctx context.Context, id string) (Checkpoints, error) {
	var k Checkpoints
	return k, c.call(ctx, "GET", "/jobs/"+id+"/checkpoints", nil, &k)
}

type Exception struct {
	At      time.Time
	Message string
	Trace   string
}

// Exceptions returns the newest first.
func (c *Client) Exceptions(ctx context.Context, id string) ([]Exception, error) {
	var h struct {
		History struct {
			Entries []struct {
				Trace     string `json:"stacktrace"`
				Timestamp int64
			}
		} `json:"exceptionHistory"`
	}
	if err := c.call(ctx, "GET", "/jobs/"+id+"/exceptions?maxExceptions=10", nil, &h); err != nil {
		return nil, err
	}
	out := []Exception{}
	for _, e := range h.History.Entries {
		out = append(out, Exception{time.UnixMilli(e.Timestamp).UTC(), Explain(e.Trace), e.Trace})
	}
	return out, nil
}

// BlockingEvent is what the runner throws when a node has onError "fail".
type BlockingEvent struct {
	Node      string
	EventID   string `json:"event_id"`
	Topic     string
	Partition int32
	Offset    int64
	Class     string `json:"error_class"`
	Message   string
}

// Blocking finds the event a job is stuck on in its stack trace.
func Blocking(trace string) (b BlockingEvent, ok bool) {
	_, after, found := strings.Cut(trace, "streamops-blocking-event ")
	return b, found && json.NewDecoder(strings.NewReader(after)).Decode(&b) == nil
}

// Explain says in one line why a job failed.
func Explain(trace string) string {
	if b, ok := Blocking(trace); ok {
		return fmt.Sprintf("Node %s stopped on the event at %s:%d:%d: %s", b.Node, b.Topic, b.Partition, b.Offset, b.Message)
	}
	cause := RootCause(trace)
	if strings.HasPrefix(cause, "NoResourceAvailableException") {
		return "Flink has no free task slots. Stop another pipeline, use fewer parallel copies, or add a TaskManager."
	}
	return cause
}

// Sum adds up metrics over a vertex's subtasks. Names it does not have are left out.
func (c *Client) Sum(ctx context.Context, job, vertex string, names []string) (map[string]float64, error) {
	var got []struct {
		ID  string
		Sum float64
	}
	path := "/jobs/" + job + "/vertices/" + vertex + "/subtasks/metrics"
	if err := c.call(ctx, "GET", path, nil, &got); err != nil {
		return nil, err
	}
	// Asking for one unknown metric makes Flink answer with none at all.
	var known []string
	for _, m := range got {
		if slices.Contains(names, m.ID) {
			known = append(known, m.ID)
		}
	}
	out := map[string]float64{}
	if len(known) == 0 {
		return out, nil
	}
	got = nil
	err := c.call(ctx, "GET", path+"?agg=sum&get="+url.QueryEscape(strings.Join(known, ",")), nil, &got)
	for _, m := range got {
		out[m.ID] = m.Sum
	}
	return out, err
}

// Backpressure is ok, low or high, or empty while Flink has not measured it.
func (c *Client) Backpressure(ctx context.Context, job, vertex string) (string, error) {
	var b struct {
		Status string
		Level  string `json:"backpressureLevel"`
	}
	return b.Level, c.call(ctx, "GET", "/jobs/"+job+"/vertices/"+vertex+"/backpressure", nil, &b)
}
