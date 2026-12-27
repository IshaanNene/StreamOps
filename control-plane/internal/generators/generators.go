// Package generators starts, stops and follows event generator runs.
package generators

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/ops"
	"github.com/IshaanNene/StreamOps/control-plane/internal/store"
)

const (
	maxActive         = 4
	defaultPartitions = 4
	pollEvery         = 500 * time.Millisecond
	// Seeds above 2^53 would be rounded by JavaScript clients.
	maxSeed = 1 << 53
)

type TopicCreator interface {
	CreateTopic(ctx context.Context, name string, partitions int32, retentionMs *int64) (bool, error)
}

type Service struct {
	store   *store.Store
	client  *Client
	topics  TopicCreator
	publish func(string, any)
}

func New(s *store.Store, c *Client, t TopicCreator, publish func(string, any)) *Service {
	return &Service{store: s, client: c, topics: t, publish: publish}
}

func (s *Service) Handlers() map[api.OperationKind]ops.Handler {
	return map[api.OperationKind]ops.Handler{
		api.GeneratorStart: {Run: s.runStart, Failed: s.startFailed},
		api.GeneratorStop:  {Run: s.runStop},
	}
}

// Start queues a run. The seed is chosen here, before anything is produced, so
// a retry cannot generate different events.
func (s *Service) Start(ctx context.Context, req api.StartGeneratorRequest, key string) (store.Operation, error) {
	cfg := api.GeneratorConfig{Topic: req.Topic, Count: req.Count, RatePerSecond: req.RatePerSecond, DiscountRatio: 0.8}
	if req.MalformedRatio != nil {
		cfg.MalformedRatio = *req.MalformedRatio
	}
	if req.DiscountRatio != nil {
		cfg.DiscountRatio = *req.DiscountRatio
	}
	seed := rand.Int64N(maxSeed)
	if req.Seed != nil {
		seed = *req.Seed
	}
	id, err := uuid.NewV7()
	if err != nil {
		return store.Operation{}, err
	}
	return s.store.CreateOperation(ctx, store.NewOperation{
		Kind: api.GeneratorStart, TargetType: "generator_run", TargetID: id.String(), IdempotencyKey: key,
		Input: req, Request: startBody{ID: id, Seed: seed, Config: cfg},
	}, func(tx pgx.Tx) error { return store.InsertRun(ctx, tx, id, cfg, seed, maxActive) })
}

func (s *Service) Stop(ctx context.Context, id uuid.UUID, key string) (store.Operation, error) {
	if _, err := s.store.GetRun(ctx, id); err != nil {
		return store.Operation{}, err
	}
	target := map[string]string{"id": id.String()}
	return s.store.CreateOperation(ctx, store.NewOperation{
		Kind: api.GeneratorStop, TargetType: "generator_run", TargetID: id.String(), IdempotencyKey: key,
		Input: target, Request: target,
	}, nil)
}

func (s *Service) runStart(ctx context.Context, op store.Operation) error {
	var body startBody
	if err := json.Unmarshal(op.Request, &body); err != nil {
		return err
	}
	if _, err := s.topics.CreateTopic(ctx, body.Config.Topic, defaultPartitions, nil); err != nil {
		return err
	}
	st, err := s.client.start(ctx, body)
	if err != nil {
		return err
	}
	return s.record(ctx, body.ID, st)
}

func (s *Service) startFailed(ctx context.Context, op store.Operation, cause error) error {
	id, err := uuid.Parse(op.TargetId)
	if err != nil {
		return err
	}
	return s.record(ctx, id, status{State: api.GeneratorRunStateFailed, Error: apperr.From(cause).Error()})
}

func (s *Service) runStop(ctx context.Context, op store.Operation) error {
	id, err := uuid.Parse(op.TargetId)
	if err != nil {
		return err
	}
	run, err := s.store.GetRun(ctx, id)
	if err != nil {
		return err
	}
	if run.EndedAt != nil {
		return nil
	}
	st, err := s.client.stop(ctx, id)
	if errors.Is(err, errUnknownRun) {
		if run.State == api.GeneratorRunStateStarting {
			// The start has not reached the generator yet. Try again shortly.
			return apperr.Unavailable(service, err)
		}
		return s.lost(ctx, run)
	}
	if err != nil {
		return err
	}
	return s.record(ctx, id, st)
}

// Follow copies progress from the generator until ctx is done. It reads the
// list of runs from the database, so it resumes after a restart.
func (s *Service) Follow(ctx context.Context) {
	t := time.NewTicker(pollEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		runs, err := s.store.RunningRuns(ctx)
		if err != nil {
			continue // reported by the health probe
		}
		for _, run := range runs {
			st, err := s.client.get(ctx, run.Id)
			switch {
			case errors.Is(err, errUnknownRun):
				err = s.lost(ctx, run)
			case err != nil:
				continue // the generator is down; it may still have the run
			case st.State != run.State || st.Produced != run.Produced || st.Malformed != run.Malformed:
				err = s.record(ctx, run.Id, st)
			}
			if err != nil && ctx.Err() == nil {
				slog.Warn("record generator progress", "run", run.Id, "error", err)
			}
		}
	}
}

func (s *Service) lost(ctx context.Context, run api.GeneratorRun) error {
	return s.record(ctx, run.Id, status{State: api.GeneratorRunStateFailed, Produced: run.Produced, Malformed: run.Malformed,
		Error: "The generator restarted and lost this run. Events already produced are still in Kafka."})
}

func (s *Service) record(ctx context.Context, id uuid.UUID, st status) error {
	run, changed, err := s.store.UpdateRun(ctx, id, st.State, st.Produced, st.Malformed, st.Error)
	if err == nil && changed {
		s.publish("generator", run)
	}
	return err
}
