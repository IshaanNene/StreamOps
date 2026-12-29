package server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/kafka"
	"github.com/IshaanNene/StreamOps/control-plane/internal/ops"
	"github.com/IshaanNene/StreamOps/control-plane/internal/pipeline"
	"github.com/IshaanNene/StreamOps/control-plane/internal/recovery"
	"github.com/IshaanNene/StreamOps/control-plane/internal/store"
)

const (
	// The console's proxy gives up after 30 seconds.
	dryRunTimeout = 25 * time.Second
	defaultRate   = 100
	shownPayload  = 1 << 20
)

// ReplayHandlers finish replay operations, whose decision is already stored.
func ReplayHandlers(r *recovery.Replayer) map[api.OperationKind]ops.Handler {
	h := ops.Handler{Run: func(context.Context, store.Operation) error { r.Wake(); return nil }}
	return map[api.OperationKind]ops.Handler{api.FailureDiscard: h, api.ReplayStart: h, api.ReplayCancel: h}
}

func pageSize(limit *int) (int, error) {
	n := 50
	if limit != nil {
		n = *limit
	}
	return n, between("limit", n, 1, 200)
}

func filterOf(f *api.FailureFilter) (api.FailureFilter, error) {
	switch {
	case f == nil:
		return api.FailureFilterOpen, nil
	case !f.Valid():
		return "", apperr.Invalid("status", "status must be open, resolved or discarded.")
	}
	return *f, nil
}

func (s *Server) ListFailureGroups(w http.ResponseWriter, r *http.Request, id uuid.UUID, p api.ListFailureGroupsParams) {
	filter, err := filterOf(p.Status)
	if err != nil {
		fail(w, r, err)
		return
	}
	items, err := s.Store.FailureGroups(r.Context(), id, filter)
	reply(w, r, http.StatusOK, api.FailureGroupList{Items: items}, err)
}

func (s *Server) ListFailures(w http.ResponseWriter, r *http.Request, id uuid.UUID, p api.ListFailuresParams) {
	limit, err1 := pageSize(p.Limit)
	filter, err2 := filterOf(p.Status)
	if err := first(err1, err2); err != nil {
		fail(w, r, err)
		return
	}
	items, err := s.Store.ListFailures(r.Context(), id, filter, p.Fingerprint, p.Cursor, limit+1)
	out := api.FailureList{Items: items}
	if len(items) > limit {
		out.Items = items[:limit]
		next := store.FailureCursor(items[limit-1])
		out.NextCursor = &next
	}
	reply(w, r, http.StatusOK, out, err)
}

func (s *Server) GetFailure(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	ctx, cancel := context.WithTimeout(r.Context(), requestTimeout)
	defer cancel()
	f, content, attempts, err := s.Store.GetFailure(ctx, id)
	if err != nil {
		fail(w, r, err)
		return
	}
	out := api.FailureDetail{Failure: f, Key: kafka.Encode(content.Key, shownPayload), Attempts: attempts, Headers: []api.Header{}, PayloadState: api.Available}
	for _, h := range content.Headers {
		out.Headers = append(out.Headers, api.Header{Key: h.Key, Value: *cmp.Or(kafka.Encode(h.Value, 1024), &api.Bytes{Encoding: api.Utf8})})
	}
	found, err := recovery.Content(ctx, s.Kafka, store.Ref{Topic: f.SourceTopic, Partition: f.SourcePartition, Offset: f.SourceOffset}, &content)
	switch {
	case err == nil && !found:
		out.PayloadState = api.Expired
	case err == nil && content.Size == nil:
		out.PayloadState = api.Null
	default:
		out.Payload = kafka.Encode(content.Payload, shownPayload)
	}
	reply(w, r, http.StatusOK, out, err)
}

func checkSelection(sel api.FailureSelection) error {
	switch {
	case sel.Status != nil && !sel.Status.Valid():
		return apperr.Invalid("selection.status", "status must be open or resolved.")
	case sel.Ids != nil && len(*sel.Ids) > 1000:
		return apperr.Invalid("selection.ids", "Choose up to 1000 events by ID, or choose whole groups.")
	case sel.Fingerprints != nil && len(*sel.Fingerprints) > 200:
		return apperr.Invalid("selection.fingerprints", "Choose up to 200 groups.")
	}
	return nil
}

func (s *Server) DiscardFailures(w http.ResponseWriter, r *http.Request, p api.DiscardFailuresParams) {
	var req api.DiscardRequest
	err := first(checkKey(p.IdempotencyKey), decode(w, r, &req), checkSelection(req.Selection))
	if req.Reason = strings.TrimSpace(req.Reason); err == nil && (req.Reason == "" || utf8.RuneCountInString(req.Reason) > 500 || strings.ContainsRune(req.Reason, 0)) {
		err = apperr.Invalid("reason", "Give a reason of up to 500 characters. It is kept with the events.")
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	op, err := s.Store.CreateOperation(r.Context(), store.NewOperation{Kind: api.FailureDiscard, TargetType: "pipeline", TargetID: req.PipelineId.String(),
		IdempotencyKey: p.IdempotencyKey, Input: req, Request: req}, func(tx pgx.Tx) error { return store.Discard(r.Context(), tx, req) })
	if err == nil {
		s.Hub.Publish("failures", recovery.Changed{PipelineID: req.PipelineId})
	}
	s.accept(w, r, op, err)
}

func (s *Server) CreateReplay(w http.ResponseWriter, r *http.Request) {
	var req api.CreateReplayRequest
	err := first(decode(w, r, &req), checkSelection(req.Selection))
	rate := defaultRate
	if req.RatePerSecond != nil {
		rate = *req.RatePerSecond
	}
	if err = first(err, between("rate_per_second", rate, 1, 10_000)); err != nil {
		fail(w, r, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), dryRunTimeout)
	defer cancel()
	pre, items, err := s.dryRun(ctx, req)
	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		err = apperr.Invalid("selection", "Checking these events takes too long. Choose fewer.")
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	out, err := s.Store.CreateReplay(r.Context(), req, rate, pre, items)
	reply(w, r, http.StatusCreated, out, err)
}

// dryRun runs the selected events through a version without writing anything.
func (s *Server) dryRun(ctx context.Context, req api.CreateReplayRequest) (api.ReplayPreflight, []store.NewItem, error) {
	var pre api.ReplayPreflight
	p, err := s.Store.GetPipeline(ctx, req.PipelineId)
	if err != nil {
		return pre, nil, err
	}
	v, err := s.Store.GetVersion(ctx, req.PipelineId, req.TargetVersionId)
	if err != nil {
		return pre, nil, err
	}
	d, err := pipeline.NewDryRun(v.Spec)
	if err != nil {
		return pre, nil, err
	}
	pre.NotChecked, pre.Failures = d.Sinks(), []api.PreflightFailure{}
	why := map[string]*api.PreflightFailure{}
	var items []store.NewItem
	pre.LeftOut, err = s.Store.SelectFailures(ctx, p, req.Selection, func(f store.Selected) error {
		if !d.Has(f.Node) {
			e := apperr.Conflict(fmt.Sprintf("Version %d has no step called %s, where some of these events failed. Choose another version, or leave those events out.", v.Version, f.Node))
			e.NodeID = f.Node
			return e
		}
		pre.Selected++
		pre.SameVersionAsFailure = pre.SameVersionAsFailure || f.Version == req.TargetVersionId
		found, err := recovery.Content(ctx, s.Kafka, f.Ref, &f.Content)
		if err != nil {
			return err
		}
		if !found {
			pre.PayloadExpired++
			return ctx.Err()
		}
		sinks, node, err := d.Try(f.Node, f.Payload)
		switch {
		case err != nil:
			pre.WouldFail++
			key := node + "\n" + recovery.Fingerprint(node, "", err.Error())
			if why[key] == nil {
				why[key] = &api.PreflightFailure{NodeId: node, Message: err.Error(), FailureId: f.ID}
			}
			why[key].Count++
			return ctx.Err()
		case len(sinks) == 0:
			pre.WouldFilter++
		default:
			pre.WouldPass++
		}
		items = append(items, store.NewItem{FailureID: f.ID, Sinks: sinks})
		return ctx.Err()
	})
	for _, f := range why {
		pre.Failures = append(pre.Failures, *f)
	}
	slices.SortFunc(pre.Failures, func(a, b api.PreflightFailure) int {
		return cmp.Or(cmp.Compare(b.Count, a.Count), cmp.Compare(a.NodeId, b.NodeId), cmp.Compare(a.Message, b.Message))
	})
	pre.Failures = pre.Failures[:min(len(pre.Failures), 20)]
	return pre, items, err
}

func (s *Server) GetReplay(w http.ResponseWriter, r *http.Request, id uuid.UUID) {
	out, err := s.Store.GetReplay(r.Context(), id)
	reply(w, r, http.StatusOK, out, err)
}

func (s *Server) ListReplays(w http.ResponseWriter, r *http.Request, id uuid.UUID, p api.ListReplaysParams) {
	limit, err := pageSize(p.Limit)
	var cursor *uuid.UUID
	if err == nil && p.Cursor != nil {
		c, e := uuid.Parse(*p.Cursor)
		if cursor = &c; e != nil {
			err = apperr.Invalid("cursor", "Use next_cursor from the page before.")
		}
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	items, err := s.Store.ListReplays(r.Context(), id, cursor, limit+1)
	out := api.ReplayList{Items: items}
	if len(items) > limit {
		out.Items = items[:limit]
		next := items[limit-1].Id.String()
		out.NextCursor = &next
	}
	reply(w, r, http.StatusOK, out, err)
}

func (s *Server) ListReplayItems(w http.ResponseWriter, r *http.Request, id uuid.UUID, p api.ListReplayItemsParams) {
	limit, err := pageSize(p.Limit)
	after := -1
	if err == nil && p.Cursor != nil {
		if after, err = strconv.Atoi(*p.Cursor); err != nil {
			err = apperr.Invalid("cursor", "Use next_cursor from the page before.")
		}
	}
	if err == nil && p.State != nil && !p.State.Valid() {
		err = apperr.Invalid("state", "There is no such state.")
	}
	if err != nil {
		fail(w, r, err)
		return
	}
	items, last, err := s.Store.ListReplayItems(r.Context(), id, p.State, after, limit)
	out := api.ReplayItemList{Items: items}
	if len(items) == limit {
		next := strconv.Itoa(last)
		out.NextCursor = &next
	}
	reply(w, r, http.StatusOK, out, err)
}

// changeReplay queues an operation on a replay together with the rows it changes.
func (s *Server) changeReplay(w http.ResponseWriter, r *http.Request, kind api.OperationKind, id uuid.UUID, key string, apply func(context.Context, pgx.Tx, uuid.UUID) error) {
	if err := checkKey(key); err != nil {
		fail(w, r, err)
		return
	}
	input := map[string]any{"replay": id}
	op, err := s.Store.CreateOperation(r.Context(), store.NewOperation{Kind: kind, TargetType: "replay", TargetID: id.String(), IdempotencyKey: key, Input: input, Request: input},
		func(tx pgx.Tx) error { return apply(r.Context(), tx, id) })
	if err == nil {
		if now, err := s.Store.GetReplay(r.Context(), id); err == nil {
			s.Hub.Publish("replay", now)
			s.Hub.Publish("failures", recovery.Changed{PipelineID: now.PipelineId})
		}
	}
	s.accept(w, r, op, err)
}

func (s *Server) StartReplay(w http.ResponseWriter, r *http.Request, id uuid.UUID, p api.StartReplayParams) {
	s.changeReplay(w, r, api.ReplayStart, id, p.IdempotencyKey, store.StartReplay)
}

func (s *Server) CancelReplay(w http.ResponseWriter, r *http.Request, id uuid.UUID, p api.CancelReplayParams) {
	s.changeReplay(w, r, api.ReplayCancel, id, p.IdempotencyKey, store.CancelReplay)
}
