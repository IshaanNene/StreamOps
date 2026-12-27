package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
)

const runColumns = `id, config, seed, state, produced, malformed, error, started_at, ended_at`

func scanRun(row pgx.Row) (api.GeneratorRun, error) {
	var r api.GeneratorRun
	var config []byte
	err := row.Scan(&r.Id, &config, &r.Seed, &r.State, &r.Produced, &r.Malformed, &r.Error, &r.StartedAt, &r.EndedAt)
	if err == nil {
		err = json.Unmarshal(config, &r.Config)
	}
	return r, err
}

func (s *Store) runs(ctx context.Context, sql string, args ...any) ([]api.GeneratorRun, error) {
	if err := s.check(); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, classify(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (api.GeneratorRun, error) { return scanRun(r) })
	return out, classify(err)
}

// InsertRun runs inside CreateOperation, so a run always has its operation.
func InsertRun(ctx context.Context, tx pgx.Tx, id uuid.UUID, cfg api.GeneratorConfig, seed int64, maxActive int) error {
	// Serialises starts, so two requests cannot both take the last slot.
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(7263542)`); err != nil {
		return err
	}
	var active int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM generator_runs WHERE state IN ('starting', 'running')`).Scan(&active); err != nil {
		return err
	}
	if active >= maxActive {
		return apperr.Conflict("Too many generator runs are active. Stop one first.")
	}
	config, err := json.Marshal(cfg)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO generator_runs (id, config, seed, started_by)
		VALUES ($1, $2, $3, (SELECT id FROM users WHERE handle = 'local'))`, id, config, seed)
	return err
}

// ListRuns returns newest first. IDs are UUIDv7, so they sort by creation time.
func (s *Store) ListRuns(ctx context.Context, before *uuid.UUID, limit int) ([]api.GeneratorRun, error) {
	return s.runs(ctx, `SELECT `+runColumns+` FROM generator_runs
		WHERE $1::uuid IS NULL OR id < $1 ORDER BY id DESC LIMIT $2`, before, limit)
}

func (s *Store) RunningRuns(ctx context.Context) ([]api.GeneratorRun, error) {
	return s.runs(ctx, `SELECT `+runColumns+` FROM generator_runs WHERE state = 'running'`)
}

func (s *Store) GetRun(ctx context.Context, id uuid.UUID) (api.GeneratorRun, error) {
	runs, err := s.runs(ctx, `SELECT `+runColumns+` FROM generator_runs WHERE id = $1`, id)
	if err != nil {
		return api.GeneratorRun{}, err
	}
	if len(runs) == 0 {
		return api.GeneratorRun{}, apperr.NotFound("Generator run")
	}
	return runs[0], nil
}

// UpdateRun records progress. A finished run is never changed, so a late poll
// cannot reopen it; in that case ok is false.
func (s *Store) UpdateRun(ctx context.Context, id uuid.UUID, state api.GeneratorRunState, produced, malformed int64, errText string) (run api.GeneratorRun, ok bool, err error) {
	run, err = scanRun(s.pool.QueryRow(ctx, `
		UPDATE generator_runs SET state = $2, produced = $3, malformed = $4, error = NULLIF($5, ''),
			ended_at = CASE WHEN $2 IN ('completed', 'stopped', 'failed') THEN now() END
		WHERE id = $1 AND state IN ('starting', 'running')
		RETURNING `+runColumns, id, state, produced, malformed, errText))
	if errors.Is(err, pgx.ErrNoRows) {
		return run, false, nil
	}
	return run, err == nil, classify(err)
}
