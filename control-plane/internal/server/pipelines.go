package server

import (
	"context"
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/ops"
	"github.com/IshaanNene/StreamOps/control-plane/internal/pipeline"
	"github.com/IshaanNene/StreamOps/control-plane/internal/reconcile"
	"github.com/IshaanNene/StreamOps/control-plane/internal/store"
)

const previewEvents = 200

var slug = regexp.MustCompile(`^[a-z][a-z0-9-]{1,38}[a-z0-9]$`)

// PipelineHandlers finish pipeline operations. The database already holds the
// decision, so all that is left is to have it acted on.
func PipelineHandlers(r *reconcile.Reconciler) map[api.OperationKind]ops.Handler {
	h := ops.Handler{Run: func(context.Context, store.Operation) error { r.Wake(); return nil }}
	return map[api.OperationKind]ops.Handler{api.PipelineCreate: h, api.PipelineSave: h, api.PipelineDeploy: h, api.PipelineStop: h, api.PipelineRestart: h}
}

func (s *Server) ListPipelines(w http.ResponseWriter, r *http.Request) {
	items, err := s.Store.ListPipelines(r.Context())
	for i := range items {
		s.Reconciler.Label(&items[i])
	}
	reply(w, r, http.StatusOK, api.PipelineList{Items: items}, err)
}

func (s *Server) GetPipeline(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	d, err := s.Store.GetPipelineDetail(r.Context(), id)
	s.Reconciler.Label(&d.Pipeline)
	reply(w, r, http.StatusOK, d, err)
}

func (s *Server) ListSinkTables(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	items, err := s.Sink.Tables(ctx)
	reply(w, r, http.StatusOK, api.SinkTableList{Items: items}, err)
}

// world asks every service at once. One that is down leaves its part empty.
func (s *Server) world(ctx context.Context) pipeline.World {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var w pipeline.World
	var wg sync.WaitGroup
	wg.Go(func() {
		if topics, err := s.Kafka.Topics(ctx); err == nil {
			w.Topics = []string{}
			for _, t := range topics {
				if !t.Internal {
					w.Topics = append(w.Topics, t.Name)
				}
			}
		}
	})
	wg.Go(func() {
		if tables, err := s.Sink.Tables(ctx); err == nil {
			w.Tables = append([]api.SinkTable{}, tables...)
		}
	})
	wg.Go(func() {
		// Without a worker there are no slots, which says nothing about the spec.
		if o, err := s.Flink.Overview(ctx); err == nil && o.TaskManagers > 0 {
			w.Slots = &o.Slots
		}
	})
	wg.Wait()
	return w
}

func invalidPipeline(issues []api.PipelineIssue) error {
	e := &apperr.Error{Status: http.StatusUnprocessableEntity, Code: apperr.CodePipeline, Title: "The pipeline has mistakes", Detail: issues[0].Message, Issues: issues}
	if issues[0].NodeId != nil {
		e.NodeID = *issues[0].NodeId
	}
	return e
}

func (s *Server) ValidatePipeline(w http.ResponseWriter, r *http.Request) {
	var spec api.PipelineSpec
	if err := decode(w, r, &spec); err != nil {
		fail(w, r, err)
		return
	}
	out := pipeline.Check(spec)
	out = append(out, pipeline.CheckAgainst(spec, "", s.world(r.Context()))...)
	reply(w, r, http.StatusOK, api.PipelineIssues{Items: out}, nil)
}

func (s *Server) PreviewPipeline(w http.ResponseWriter, r *http.Request) {
	var spec api.PipelineSpec
	err := decode(w, r, &spec)
	if err == nil {
		if issues := pipeline.Check(spec); len(issues) > 0 {
			err = invalidPipeline(issues)
		}
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	_, source := pipeline.SourceOf(spec)
	records, err := s.Kafka.Newest(ctx, source.Topic, previewEvents)
	if err != nil {
		fail(w, r, err)
		return
	}
	out, err := pipeline.Preview(spec, records, time.Now().Add(5*time.Second))
	reply(w, r, http.StatusOK, out, err)
}

func checkNote(note *string) error {
	if note != nil && utf8.RuneCountInString(*note) > 500 {
		return apperr.Invalid("note", "A note can have up to 500 characters.")
	}
	return nil
}

func (s *Server) CreatePipeline(w http.ResponseWriter, r *http.Request, p api.CreatePipelineParams) {
	var req api.CreatePipelineRequest
	err := first(checkKey(p.IdempotencyKey), decode(w, r, &req))
	if err == nil {
		req.Name = strings.TrimSpace(req.Name)
		err = checkNote(req.Note)
	}
	switch {
	case err != nil:
	case req.Name == "" || utf8.RuneCountInString(req.Name) > 100:
		err = apperr.Invalid("name", "The name must have 1 to 100 characters.")
	case !slug.MatchString(req.Slug):
		err = apperr.Invalid("slug", "Use 3 to 40 lowercase letters, digits or hyphens, starting with a letter and not ending with a hyphen.")
	default:
		if issues := pipeline.Check(req.Spec); len(issues) > 0 {
			err = invalidPipeline(issues)
		}
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	id, err := uuid.NewV7()
	if err != nil {
		fail(w, r, err)
		return
	}
	op, err := s.Store.CreateOperation(r.Context(), store.NewOperation{Kind: api.PipelineCreate, TargetType: "pipeline", TargetID: id.String(),
		IdempotencyKey: p.IdempotencyKey, Input: req, Request: req},
		func(tx pgx.Tx) error { return store.InsertPipeline(r.Context(), tx, id, req) })
	s.accept(w, r, op, err)
}

// change queues an operation on one pipeline together with the rows it writes.
func (s *Server) change(w http.ResponseWriter, r *http.Request, kind api.OperationKind, id uuid.UUID, key string, input any, apply func(pgx.Tx) error) {
	op, err := s.Store.CreateOperation(r.Context(), store.NewOperation{Kind: kind, TargetType: "pipeline", TargetID: id.String(), IdempotencyKey: key,
		Input: map[string]any{"pipeline": id, "input": input}, Request: map[string]any{"pipeline": id, "input": input}}, apply)
	s.accept(w, r, op, err)
}

func (s *Server) SavePipelineVersion(w http.ResponseWriter, r *http.Request, id uuid.UUID, p api.SavePipelineVersionParams) {
	var req api.SaveVersionRequest
	err := first(checkKey(p.IdempotencyKey), decode(w, r, &req))
	if err == nil {
		err = checkNote(req.Note)
	}
	if err == nil {
		if issues := pipeline.Check(req.Spec); len(issues) > 0 {
			err = invalidPipeline(issues)
		}
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	s.change(w, r, api.PipelineSave, id, p.IdempotencyKey, req, func(tx pgx.Tx) error { return store.InsertVersion(r.Context(), tx, id, req.Spec, req.Note) })
}

func (s *Server) DeployPipeline(w http.ResponseWriter, r *http.Request, id uuid.UUID, p api.DeployPipelineParams) {
	var req api.DeployRequest
	if err := first(checkKey(p.IdempotencyKey), decode(w, r, &req)); err != nil {
		fail(w, r, err)
		return
	}
	found, err := s.Store.GetPipeline(r.Context(), id)
	var v api.PipelineVersion
	if err == nil {
		v, err = s.Store.GetVersion(r.Context(), id, req.VersionId)
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	issues := pipeline.CheckAgainst(v.Spec, found.Slug, s.world(r.Context()))
	if errs := pipeline.Errors(issues); len(errs) > 0 {
		fail(w, r, invalidPipeline(errs))
		return
	}
	if len(issues) > 0 { // what could not be checked could fail once the old job has stopped
		fail(w, r, apperr.Unavailable("pipeline check", fmt.Errorf("%s", issues[0].Message)))
		return
	}
	s.change(w, r, api.PipelineDeploy, id, p.IdempotencyKey, req, func(tx pgx.Tx) error {
		return store.Deploy(r.Context(), tx, id, v, req.AllowStateLoss != nil && *req.AllowStateLoss)
	})
}

func (s *Server) StopPipeline(w http.ResponseWriter, r *http.Request, id uuid.UUID, p api.StopPipelineParams) {
	if err := checkKey(p.IdempotencyKey); err != nil {
		fail(w, r, err)
		return
	}
	s.change(w, r, api.PipelineStop, id, p.IdempotencyKey, nil, func(tx pgx.Tx) error { return store.Stop(r.Context(), tx, id) })
}

func (s *Server) RestartPipeline(w http.ResponseWriter, r *http.Request, id uuid.UUID, p api.RestartPipelineParams) {
	if err := checkKey(p.IdempotencyKey); err != nil {
		fail(w, r, err)
		return
	}
	s.change(w, r, api.PipelineRestart, id, p.IdempotencyKey, nil, func(tx pgx.Tx) error { return store.Restart(r.Context(), tx, id) })
}

func (s *Server) GetPipelineJob(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	job, err := s.PipelineJob(ctx, id)
	reply(w, r, http.StatusOK, job, err)
}

// PipelineJob reads a pipeline's current job from Flink and its lag from Kafka.
func (s *Server) PipelineJob(ctx context.Context, id uuid.UUID) (api.PipelineJob, error) {
	d, err := s.Store.GetPipelineDetail(ctx, id)
	if err != nil {
		return api.PipelineJob{}, err
	}
	if d.Pipeline.Deployment == nil {
		return api.PipelineJob{}, apperr.NotFound("Job")
	}
	var spec api.PipelineSpec
	for _, v := range d.Versions {
		if v.Id == d.Pipeline.Deployment.VersionId {
			spec = v.Spec
		}
	}
	return reconcile.Job(ctx, s.Flink, s.Kafka, d.Pipeline.Slug, spec, d.Pipeline.Deployment.FlinkJobId)
}
