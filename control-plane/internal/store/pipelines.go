package store

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/pipeline"
)

// Deployment is an api.Deployment plus what the reconciler needs to act on it.
type Deployment struct {
	api.Deployment
	PipelineID   uuid.UUID
	Slug         string
	Spec         pipeline.Spec
	StopTrigger  string
	SkipSnapshot bool
}

const deploymentColumns = `d.id, d.version_id, v.version, d.state, d.state_at, d.flink_job_id, d.restored_from, d.last_checkpoint,
	d.final_snapshot, d.error, d.created_at, d.started_at, d.ended_at, d.pipeline_id, p.slug, v.spec, COALESCE(d.stop_trigger, ''), d.skip_snapshot`

const deploymentTables = ` FROM deployments d JOIN pipeline_versions v ON v.id = d.version_id JOIN pipelines p ON p.id = d.pipeline_id `

// Active first, then the one waiting, then the most recently ended.
const currentFirst = `CASE d.state WHEN 'pending' THEN 1 WHEN 'stopped' THEN 2 WHEN 'failed' THEN 2 ELSE 0 END, d.id DESC`

func scanDeployment(row pgx.Row) (Deployment, error) {
	var d Deployment
	var spec []byte
	err := row.Scan(&d.Id, &d.VersionId, &d.Version, &d.State, &d.StateAt, &d.FlinkJobId, &d.RestoredFrom, &d.LastCheckpoint,
		&d.FinalSnapshot, &d.Error, &d.CreatedAt, &d.StartedAt, &d.EndedAt, &d.PipelineID, &d.Slug, &spec, &d.StopTrigger, &d.SkipSnapshot)
	if err == nil {
		err = json.Unmarshal(spec, &d.Spec)
	}
	return d, err
}

type querier interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
}

func deployments(ctx context.Context, q querier, where string, args ...any) ([]Deployment, error) {
	rows, err := q.Query(ctx, `SELECT `+deploymentColumns+deploymentTables+where, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (Deployment, error) { return scanDeployment(r) })
}

func (s *Store) pipelines(ctx context.Context, id *uuid.UUID) ([]api.Pipeline, error) {
	if err := s.check(); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		SELECT p.id, p.slug, p.name, p.desired_state, w.version, (SELECT max(version) FROM pipeline_versions WHERE pipeline_id = p.id),
			(SELECT count(*) FROM failed_events f WHERE f.pipeline_id = p.id AND f.status IN ('open', 'replaying')), p.created_at
		FROM pipelines p LEFT JOIN pipeline_versions w ON w.id = p.desired_version_id
		WHERE p.archived_at IS NULL AND ($1::uuid IS NULL OR p.id = $1) ORDER BY lower(p.name), p.id`, id)
	if err != nil {
		return nil, classify(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (api.Pipeline, error) {
		var p api.Pipeline
		return p, r.Scan(&p.Id, &p.Slug, &p.Name, &p.DesiredState, &p.DesiredVersion, &p.LatestVersion, &p.OpenFailures, &p.CreatedAt)
	})
	if err != nil {
		return nil, classify(err)
	}
	rows, err = s.pool.Query(ctx, `SELECT DISTINCT ON (d.pipeline_id) `+deploymentColumns+deploymentTables+`
		WHERE $1::uuid IS NULL OR d.pipeline_id = $1 ORDER BY d.pipeline_id, `+currentFirst, id)
	if err != nil {
		return nil, classify(err)
	}
	current, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Deployment, error) { return scanDeployment(r) })
	for i := range out {
		for _, d := range current {
			if d.PipelineID == out[i].Id {
				out[i].Deployment = &d.Deployment
			}
		}
	}
	return out, classify(err)
}

func (s *Store) ListPipelines(ctx context.Context) ([]api.Pipeline, error) {
	return s.pipelines(ctx, nil)
}

func (s *Store) GetPipeline(ctx context.Context, id uuid.UUID) (api.Pipeline, error) {
	found, err := s.pipelines(ctx, &id)
	if err != nil {
		return api.Pipeline{}, err
	}
	if len(found) == 0 {
		return api.Pipeline{}, apperr.NotFound("Pipeline")
	}
	return found[0], nil
}

func scanVersion(r pgx.CollectableRow) (api.PipelineVersion, error) {
	var v api.PipelineVersion
	var spec []byte
	err := r.Scan(&v.Id, &v.Version, &spec, &v.Note, &v.CreatedAt)
	if err == nil {
		err = json.Unmarshal(spec, &v.Spec)
	}
	return v, err
}

func (s *Store) GetPipelineDetail(ctx context.Context, id uuid.UUID) (api.PipelineDetail, error) {
	p, err := s.GetPipeline(ctx, id)
	if err != nil {
		return api.PipelineDetail{}, err
	}
	out := api.PipelineDetail{Pipeline: p, Deployments: []api.Deployment{}}
	rows, err := s.pool.Query(ctx, `SELECT id, version, spec, note, created_at FROM pipeline_versions
		WHERE pipeline_id = $1 ORDER BY version DESC LIMIT 50`, id)
	if err != nil {
		return out, classify(err)
	}
	if out.Versions, err = pgx.CollectRows(rows, scanVersion); err != nil {
		return out, classify(err)
	}
	all, err := deployments(ctx, s.pool, `WHERE d.pipeline_id = $1 ORDER BY d.id DESC LIMIT 50`, id)
	for _, d := range all {
		out.Deployments = append(out.Deployments, d.Deployment)
	}
	return out, classify(err)
}

func (s *Store) GetVersion(ctx context.Context, pipelineID, id uuid.UUID) (api.PipelineVersion, error) {
	if err := s.check(); err != nil {
		return api.PipelineVersion{}, err
	}
	rows, err := s.pool.Query(ctx, `SELECT id, version, spec, note, created_at FROM pipeline_versions WHERE id = $1 AND pipeline_id = $2`, id, pipelineID)
	if err != nil {
		return api.PipelineVersion{}, classify(err)
	}
	v, err := pgx.CollectExactlyOneRow(rows, scanVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return v, apperr.NotFound("Pipeline version")
	}
	return v, classify(err)
}

// InsertPipeline runs inside CreateOperation, like everything below that takes a tx.
func InsertPipeline(ctx context.Context, tx pgx.Tx, id uuid.UUID, req api.CreatePipelineRequest) error {
	tag, err := tx.Exec(ctx, `INSERT INTO pipelines (id, slug, name, created_by)
		VALUES ($1, $2, $3, (SELECT id FROM users WHERE handle = 'local')) ON CONFLICT (slug) DO NOTHING`, id, req.Slug, req.Name)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		e := apperr.Conflict(fmt.Sprintf("Another pipeline already uses the identifier %q.", req.Slug))
		e.Field = "slug"
		return e
	}
	return InsertVersion(ctx, tx, id, req.Spec, req.Note)
}

func lockPipeline(ctx context.Context, tx pgx.Tx, id uuid.UUID) (desired string, version *uuid.UUID, err error) {
	err = tx.QueryRow(ctx, `SELECT desired_state, desired_version_id FROM pipelines WHERE id = $1 AND archived_at IS NULL FOR UPDATE`, id).Scan(&desired, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		err = apperr.NotFound("Pipeline")
	}
	return desired, version, err
}

func InsertVersion(ctx context.Context, tx pgx.Tx, pipelineID uuid.UUID, spec pipeline.Spec, note *string) error {
	if _, _, err := lockPipeline(ctx, tx, pipelineID); err != nil {
		return err
	}
	b, err := json.Marshal(spec)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(b)
	_, err = tx.Exec(ctx, `INSERT INTO pipeline_versions (pipeline_id, version, spec, spec_sha256, note, created_by)
		VALUES ($1, (SELECT COALESCE(max(version), 0) + 1 FROM pipeline_versions WHERE pipeline_id = $1), $2, $3, COALESCE($4, ''),
			(SELECT id FROM users WHERE handle = 'local'))`, pipelineID, b, sum[:], note)
	return err
}

// NewJobID returns a Flink job ID. It is stored before the job is submitted.
func NewJobID() string { return strings.ReplaceAll(uuid.NewString(), "-", "") }

// queue makes a deployment the next one, in place of any that was waiting.
func queue(ctx context.Context, tx pgx.Tx, pipelineID, versionID uuid.UUID, skipSnapshot bool) error {
	if _, err := tx.Exec(ctx, `DELETE FROM deployments WHERE pipeline_id = $1 AND state = 'pending'`, pipelineID); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `INSERT INTO deployments (pipeline_id, version_id, runtime, flink_job_id, skip_snapshot)
		VALUES ($1, $2, 'compose', $3, $4)`, pipelineID, versionID, NewJobID(), skipSnapshot)
	return err
}

// Deploy records that a version should run. The reconciler does the rest.
func Deploy(ctx context.Context, tx pgx.Tx, pipelineID uuid.UUID, v api.PipelineVersion, allowStateLoss bool) error {
	if _, _, err := lockPipeline(ctx, tx, pipelineID); err != nil {
		return err
	}
	before, err := deployments(ctx, tx, `WHERE d.pipeline_id = $1 AND d.state <> 'pending' ORDER BY d.id DESC LIMIT 1`, pipelineID)
	if err != nil {
		return err
	}
	lost := false
	if len(before) > 0 {
		_, was := pipeline.SourceOf(before[0].Spec)
		node, now := pipeline.SourceOf(v.Spec)
		if lost = was.Topic != now.Topic; lost && !allowStateLoss {
			return &apperr.Error{Status: http.StatusConflict, Code: apperr.CodeStateLoss, Title: "This deploy would lose the pipeline's position", NodeID: node.Id,
				Detail: fmt.Sprintf("Node %s now reads %s instead of %s. The position in %s cannot be carried over.", node.Id, now.Topic, was.Topic, was.Topic)}
		}
	}
	if _, err := tx.Exec(ctx, `UPDATE pipelines SET desired_state = 'running', desired_version_id = $2 WHERE id = $1`, pipelineID, v.Id); err != nil {
		return err
	}
	return queue(ctx, tx, pipelineID, v.Id, lost)
}

func Stop(ctx context.Context, tx pgx.Tx, pipelineID uuid.UUID) error {
	if _, _, err := lockPipeline(ctx, tx, pipelineID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE pipelines SET desired_state = 'stopped' WHERE id = $1`, pipelineID); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `DELETE FROM deployments WHERE pipeline_id = $1 AND state = 'pending'`, pipelineID)
	return err
}

func Restart(ctx context.Context, tx pgx.Tx, pipelineID uuid.UUID) error {
	desired, version, err := lockPipeline(ctx, tx, pipelineID)
	if err != nil {
		return err
	}
	if desired != "running" || version == nil {
		return apperr.Conflict("The pipeline is stopped. Deploy a version to start it.")
	}
	return queue(ctx, tx, pipelineID, *version, false)
}

// Work is one pipeline with something running, waiting or both.
type Work struct {
	PipelineID uuid.UUID
	Running    bool // the desired state
	Active     *Deployment
	Next       *Deployment
	// Last is the most recent one that ended. The next one resumes from it.
	Last *Deployment
}

func (s *Store) Work(ctx context.Context) ([]Work, error) {
	if err := s.check(); err != nil {
		return nil, err
	}
	var out []Work
	err := pgx.BeginTxFunc(ctx, s.pool, pgx.TxOptions{IsoLevel: pgx.RepeatableRead, AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `SELECT p.id, p.desired_state = 'running' FROM pipelines p
			WHERE EXISTS (SELECT FROM deployments d WHERE d.pipeline_id = p.id AND d.state NOT IN ('stopped', 'failed')) ORDER BY p.id`)
		if err != nil {
			return err
		}
		if out, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (Work, error) {
			var w Work
			return w, r.Scan(&w.PipelineID, &w.Running)
		}); err != nil {
			return err
		}
		for i := range out {
			w := &out[i]
			live, err := deployments(ctx, tx, `WHERE d.pipeline_id = $1 AND d.state NOT IN ('stopped', 'failed')`, w.PipelineID)
			if err != nil {
				return err
			}
			for _, d := range live {
				if d.State == api.DeploymentStatePending {
					w.Next = &d
				} else {
					w.Active = &d
				}
			}
			ended, err := deployments(ctx, tx, `WHERE d.pipeline_id = $1 AND d.state IN ('stopped', 'failed') ORDER BY d.id DESC LIMIT 1`, w.PipelineID)
			if err != nil {
				return err
			}
			if len(ended) > 0 {
				w.Last = &ended[0]
			}
		}
		return nil
	})
	return out, classify(err)
}

// Change lists new values for a deployment. A nil field stays as it is and an
// empty string clears it.
type Change struct {
	State                                                           api.DeploymentState
	RestoredFrom, LastCheckpoint, FinalSnapshot, StopTrigger, Error *string
}

// UpdateDeployment applies a change if the deployment is still in the state the
// caller saw. Otherwise another step has overtaken it and ok is false.
func (s *Store) UpdateDeployment(ctx context.Context, d Deployment, c Change) (ok bool, err error) {
	return update(ctx, s.pool, d, c)
}

func update(ctx context.Context, q querier, d Deployment, c Change) (bool, error) {
	tag, err := q.Exec(ctx, `UPDATE deployments SET
			state = $3,
			state_at = CASE WHEN state = $3 THEN state_at ELSE now() END,
			started_at = CASE WHEN $3 = 'running' THEN COALESCE(started_at, now()) ELSE started_at END,
			ended_at = CASE WHEN $3 IN ('stopped', 'failed') THEN now() END,
			restored_from = CASE WHEN $4::text IS NULL THEN restored_from ELSE NULLIF($4, '') END,
			last_checkpoint = CASE WHEN $5::text IS NULL THEN last_checkpoint ELSE NULLIF($5, '') END,
			final_snapshot = CASE WHEN $6::text IS NULL THEN final_snapshot ELSE NULLIF($6, '') END,
			stop_trigger = CASE WHEN $7::text IS NULL THEN stop_trigger ELSE NULLIF($7, '') END,
			error = CASE WHEN $8::text IS NULL THEN error ELSE NULLIF($8, '') END
		WHERE id = $1 AND state = $2`, d.Id, d.State, c.State, c.RestoredFrom, c.LastCheckpoint, c.FinalSnapshot, c.StopTrigger, c.Error)
	return err == nil && tag.RowsAffected() == 1, classify(err)
}

// ReplaceDeployment ends a deployment whose job is gone and queues the same
// version again, unless the user has asked for something else in the meantime.
func (s *Store) ReplaceDeployment(ctx context.Context, d Deployment, reason string, skipSnapshot bool) error {
	return classify(pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		desired, _, err := lockPipeline(ctx, tx, d.PipelineID)
		if err != nil {
			return err
		}
		if ok, err := update(ctx, tx, d, Change{State: api.DeploymentStateFailed, Error: &reason}); err != nil || !ok {
			return err
		}
		var waiting bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM deployments WHERE pipeline_id = $1 AND state = 'pending')`, d.PipelineID).Scan(&waiting); err != nil {
			return err
		}
		if waiting || desired != "running" {
			return nil
		}
		return queue(ctx, tx, d.PipelineID, d.VersionId, skipSnapshot)
	}))
}
