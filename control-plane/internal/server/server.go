// Package server is the HTTP API described by spec/openapi.yaml.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"runtime/debug"
	"slices"
	"time"

	"github.com/google/uuid"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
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

const (
	requestTimeout = 15 * time.Second
	maxBody        = 1 << 20
)

type Server struct {
	Store        *store.Store
	Kafka        *kafka.Client
	Generators   *generators.Service
	Monitor      *monitor.Monitor
	Worker       *ops.Worker
	Hub          *stream.Hub
	Assistant    *assistant.Service
	Reconciler   *reconcile.Reconciler
	Flink        *flink.Client
	Sink         *sinkdb.Catalog
	AllowedHosts []string
}

var _ api.ServerInterface = (*Server)(nil)

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("GET /metrics", s.metrics)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { fail(w, r, apperr.NotFound("Page")) })
	api.HandlerWithOptions(s, api.StdHTTPServerOptions{
		BaseURL: "/api/v1", BaseRouter: mux,
		ErrorHandlerFunc: func(w http.ResponseWriter, r *http.Request, err error) {
			fail(w, r, apperr.Invalid(paramName(err), err.Error()))
		},
	})
	return recoverPanics(Guard(s.AllowedHosts, mux))
}

func paramName(err error) string {
	var required *api.RequiredParamError
	var header *api.RequiredHeaderError
	var format *api.InvalidParamFormatError
	switch {
	case errors.As(err, &required):
		return required.ParamName
	case errors.As(err, &header):
		return header.ParamName
	case errors.As(err, &format):
		return format.ParamName
	}
	return ""
}

// Guard stops web pages the user happens to visit from using this API, which
// has no login in Compose mode. Checking the host defeats DNS rebinding.
// Checking the origin and content type defeats cross-site form posts.
func Guard(allowed []string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		addressed := r.Host
		if h := r.Header.Get("X-Forwarded-Host"); h != "" {
			addressed = h // the console passes on the host the browser used
		}
		for _, h := range []string{r.Host, addressed} {
			if !slices.Contains(allowed, hostname(h)) {
				fail(w, r, apperr.Forbidden(fmt.Sprintf("Host %q is not allowed. Set STREAMOPS_ALLOWED_HOSTS to add it.", h)))
				return
			}
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			if origin := r.Header.Get("Origin"); origin != "" {
				if u, err := url.Parse(origin); err != nil || u.Host != addressed {
					fail(w, r, apperr.Forbidden(fmt.Sprintf("Origin %q does not match host %q.", origin, addressed)))
					return
				}
			}
			if t, _, err := mime.ParseMediaType(r.Header.Get("Content-Type")); err != nil || t != "application/json" {
				fail(w, r, apperr.Invalid("Content-Type", "Content-Type must be application/json."))
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func hostname(hostport string) string {
	if h, _, err := net.SplitHostPort(hostport); err == nil {
		return h
	}
	return hostport
}

func recoverPanics(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if v := recover(); v != nil {
				if v == http.ErrAbortHandler {
					panic(v)
				}
				slog.Error("panic", "path", r.URL.Path, "error", v, "stack", string(debug.Stack()))
				fail(w, r, errors.New("panic"))
			}
		}()
		next.ServeHTTP(w, r)
	})
}

func fail(w http.ResponseWriter, r *http.Request, err error) {
	if r.Context().Err() != nil {
		return // the client has gone
	}
	e := apperr.From(err)
	if e.Status >= 500 {
		slog.Error("request failed", "method", r.Method, "path", r.URL.Path, "code", e.Code, "error", err)
	}
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(e.Status)
	_ = json.NewEncoder(w).Encode(e.Problem())
}

func reply(w http.ResponseWriter, r *http.Request, status int, v any, err error) {
	if err != nil {
		fail(w, r, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func decode(w http.ResponseWriter, r *http.Request, v any) error {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		var typeErr *json.UnmarshalTypeError
		if errors.As(err, &typeErr) {
			return apperr.Invalid(typeErr.Field, err.Error())
		}
		return apperr.Invalid("", err.Error())
	}
	if _, err := d.Token(); err != io.EOF {
		return apperr.Invalid("", "The body must contain one JSON object.")
	}
	return nil
}

func (s *Server) GetOverview(w http.ResponseWriter, r *http.Request) {
	reply(w, r, http.StatusOK, s.Monitor.Overview(), nil)
}

func (s *Server) StreamEvents(w http.ResponseWriter, r *http.Request) {
	events, cancel := s.Hub.Subscribe()
	defer cancel()
	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-store, no-transform")
	h.Set("X-Accel-Buffering", "no")
	rc := http.NewResponseController(w)
	send := func(name string, data []byte) bool {
		// A client that stops reading must not hold the connection for ever.
		_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
		_, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", name, data)
		return err == nil && rc.Flush() == nil
	}
	first, err := json.Marshal(s.Monitor.Overview())
	if err != nil || !send("overview", first) {
		return
	}
	for {
		select {
		case <-r.Context().Done():
			return
		case e, ok := <-events:
			if !ok || !send(e.Name, e.Data) {
				return
			}
		}
	}
}

func (s *Server) ListTopics(w http.ResponseWriter, r *http.Request, p api.ListTopicsParams) {
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	all, err := s.Kafka.Topics(ctx)
	out := api.TopicList{Items: []api.Topic{}}
	for _, t := range all {
		if !t.Internal || (p.IncludeInternal != nil && *p.IncludeInternal) {
			t.EventsPerSecond = s.Monitor.Rate(t.Name)
			out.Items = append(out.Items, t)
		}
	}
	reply(w, r, http.StatusOK, out, err)
}

func (s *Server) GetTopic(w http.ResponseWriter, r *http.Request, topic api.TopicName) {
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	t, err := s.Kafka.Topic(ctx, topic)
	t.Topic.EventsPerSecond = s.Monitor.Rate(topic)
	reply(w, r, http.StatusOK, t, err)
}

var topicName = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,249}$`)

func checkTopic(field, name string) error {
	switch {
	case !topicName.MatchString(name) || name == "." || name == "..":
		return apperr.Invalid(field, "Use 1 to 249 letters, digits, dots, underscores or hyphens.")
	case len(name) >= 2 && name[:2] == "__":
		return apperr.Invalid(field, "Names starting with __ are reserved for Kafka.")
	}
	return nil
}

func between[T int | int32 | int64 | float64](field string, v, lo, hi T) error {
	if v < lo || v > hi || v != v {
		return apperr.Invalid(field, fmt.Sprintf("%s must be between %v and %v.", field, lo, hi))
	}
	return nil
}

func first(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func (s *Server) CreateTopic(w http.ResponseWriter, r *http.Request, p api.CreateTopicParams) {
	var req api.CreateTopicRequest
	err := first(checkKey(p.IdempotencyKey), decode(w, r, &req))
	if err == nil {
		err = first(checkTopic("name", req.Name), between("partitions", req.Partitions, 1, 100))
	}
	if err == nil && req.RetentionMs != nil && *req.RetentionMs < 1000 {
		err = apperr.Invalid("retention_ms", "Retention must be at least 1000 ms.")
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	op, err := s.Store.CreateOperation(r.Context(), store.NewOperation{
		Kind: api.TopicCreate, TargetType: "topic", TargetID: req.Name, IdempotencyKey: p.IdempotencyKey,
		Input: req, Request: req,
	}, nil)
	s.accept(w, r, op, err)
}

// CreateTopicHandler runs topic.create operations.
func CreateTopicHandler(k *kafka.Client) ops.Handler {
	return ops.Handler{Run: func(ctx context.Context, op store.Operation) error {
		var req api.CreateTopicRequest
		if err := json.Unmarshal(op.Request, &req); err != nil {
			return err
		}
		created, err := k.CreateTopic(ctx, req.Name, int32(req.Partitions), req.RetentionMs)
		// On a retry, "already exists" most likely means the first attempt worked.
		if err == nil && !created && op.Attempts == 1 {
			return apperr.Conflict(fmt.Sprintf("Topic %q already exists.", req.Name))
		}
		return err
	}}
}

func (s *Server) ListMessages(w http.ResponseWriter, r *http.Request, topic api.TopicName, p api.ListMessagesParams) {
	q := kafka.MessageQuery{Topic: topic, Partition: p.Partition, Offset: p.Offset, Timestamp: p.Timestamp, Limit: 50, MaxValueBytes: 4096}
	if p.Limit != nil {
		q.Limit = *p.Limit
	}
	if p.MaxValueBytes != nil {
		q.MaxValueBytes = *p.MaxValueBytes
	}
	if p.Contains != nil {
		q.Contains = *p.Contains
	}
	err := first(between("limit", q.Limit, 1, 200), between("max_value_bytes", q.MaxValueBytes, 0, 1<<20),
		between("contains", len(q.Contains), 0, 200))
	switch {
	case err != nil:
	case q.Partition != nil && *q.Partition < 0:
		err = apperr.Invalid("partition", "partition cannot be negative.")
	case q.Offset != nil && *q.Offset < 0:
		err = apperr.Invalid("offset", "offset cannot be negative.")
	case q.Offset != nil && q.Partition == nil:
		err = apperr.Invalid("partition", "offset needs a partition.")
	case q.Offset != nil && q.Timestamp != nil:
		err = apperr.Invalid("offset", "Use offset or timestamp, not both.")
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	out, err := s.Kafka.Messages(ctx, q)
	reply(w, r, http.StatusOK, out, err)
}

func (s *Server) ListGroups(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	items, err := s.Kafka.Groups(ctx)
	reply(w, r, http.StatusOK, api.GroupList{Items: items}, err)
}

func (s *Server) GetGroup(w http.ResponseWriter, r *http.Request, group string) {
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	g, err := s.Kafka.Group(ctx, group)
	reply(w, r, http.StatusOK, g, err)
}

func (s *Server) ListGenerators(w http.ResponseWriter, r *http.Request, p api.ListGeneratorsParams) {
	limit := 50
	if p.Limit != nil {
		limit = *p.Limit
	}
	if err := between("limit", limit, 1, 200); err != nil {
		fail(w, r, err)
		return
	}
	runs, err := s.Store.ListRuns(r.Context(), p.Cursor, limit+1)
	out := api.GeneratorRunList{Items: runs}
	if len(runs) > limit {
		out.Items = runs[:limit]
		out.NextCursor = &runs[limit-1].Id
	}
	reply(w, r, http.StatusOK, out, err)
}

func (s *Server) StartGenerator(w http.ResponseWriter, r *http.Request, p api.StartGeneratorParams) {
	var req api.StartGeneratorRequest
	err := first(checkKey(p.IdempotencyKey), decode(w, r, &req))
	if err == nil {
		err = first(checkTopic("topic", req.Topic), between("count", req.Count, 1, 10_000_000),
			between("rate_per_second", req.RatePerSecond, 1, 20_000))
	}
	if err == nil && req.MalformedRatio != nil {
		err = between("malformed_ratio", *req.MalformedRatio, 0, 1)
	}
	if err == nil && req.DiscountRatio != nil {
		err = between("discount_ratio", *req.DiscountRatio, 0, 1)
	}
	if err == nil && req.Seed != nil {
		err = between("seed", *req.Seed, 0, 1<<53-1)
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	op, err := s.Generators.Start(r.Context(), req, p.IdempotencyKey)
	s.accept(w, r, op, err)
}

func (s *Server) GetGenerator(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	run, err := s.Store.GetRun(r.Context(), id)
	reply(w, r, http.StatusOK, run, err)
}

func (s *Server) StopGenerator(w http.ResponseWriter, r *http.Request, id uuid.UUID, p api.StopGeneratorParams) {
	if err := checkKey(p.IdempotencyKey); err != nil {
		fail(w, r, err)
		return
	}
	op, err := s.Generators.Stop(r.Context(), id, p.IdempotencyKey)
	s.accept(w, r, op, err)
}

func (s *Server) GetOperation(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	op, err := s.Store.GetOperation(r.Context(), id)
	reply(w, r, http.StatusOK, op.Operation, err)
}

func checkKey(key string) error { return between("Idempotency-Key", len(key), 8, 128) }

func (s *Server) accept(w http.ResponseWriter, r *http.Request, op store.Operation, err error) {
	if err == nil {
		s.Worker.Wake()
		w.Header().Set("Location", "/api/v1/operations/"+op.Id.String())
	}
	reply(w, r, http.StatusAccepted, op.Operation, err)
}
