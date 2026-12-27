package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
)

// Operation is an api.Operation plus the request its worker needs.
type Operation struct {
	api.Operation
	Request json.RawMessage
}

type NewOperation struct {
	Kind           api.OperationKind
	TargetType     string
	TargetID       string
	IdempotencyKey string
	// Input is what the client asked for; reusing a key with other input is a conflict.
	Input any
	// Request is what the worker runs. It may add values chosen by the server.
	Request any
}

const operationColumns = `id, kind, target_type, target_id, state, attempts, error, created_at, finished_at, request`

func scanOperation(row pgx.Row) (Operation, error) {
	var op Operation
	var problem []byte
	err := row.Scan(&op.Id, &op.Kind, &op.TargetType, &op.TargetId, &op.State, &op.Attempts,
		&problem, &op.CreatedAt, &op.FinishedAt, &op.Request)
	if err == nil && problem != nil {
		err = json.Unmarshal(problem, &op.Error)
	}
	return op, err
}

// CreateOperation queues an operation, its audit entry and any rows written by
// also, in one transaction. A repeated idempotency key returns the first operation.
func (s *Store) CreateOperation(ctx context.Context, n NewOperation, also func(pgx.Tx) error) (Operation, error) {
	if err := s.check(); err != nil {
		return Operation{}, err
	}
	input, err := json.Marshal(n.Input)
	if err != nil {
		return Operation{}, err
	}
	request, err := json.Marshal(n.Request)
	if err != nil {
		return Operation{}, err
	}
	sum := sha256.Sum256(append([]byte(string(n.Kind)+"\n"), input...))

	var op Operation
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		op, err = scanOperation(tx.QueryRow(ctx, `
			INSERT INTO operations (kind, target_type, target_id, idempotency_key, request_sha256, request, requested_by)
			VALUES ($1, $2, $3, $4, $5, $6, (SELECT id FROM users WHERE handle = 'local'))
			ON CONFLICT (requested_by, idempotency_key) DO NOTHING
			RETURNING `+operationColumns,
			n.Kind, n.TargetType, n.TargetID, n.IdempotencyKey, sum[:], request))
		if errors.Is(err, pgx.ErrNoRows) {
			var first []byte
			if err := tx.QueryRow(ctx, `SELECT request_sha256 FROM operations
				WHERE idempotency_key = $1 AND requested_by = (SELECT id FROM users WHERE handle = 'local')`,
				n.IdempotencyKey).Scan(&first); err != nil {
				return err
			}
			if !bytes.Equal(first, sum[:]) {
				return &apperr.Error{Status: http.StatusConflict, Code: apperr.CodeIdempotency,
					Title: "Idempotency key already used", Detail: "This key was used for a different request."}
			}
			op, err = scanOperation(tx.QueryRow(ctx, `SELECT `+operationColumns+` FROM operations
				WHERE idempotency_key = $1 AND requested_by = (SELECT id FROM users WHERE handle = 'local')`,
				n.IdempotencyKey))
			return err
		}
		if err != nil {
			return err
		}
		if also != nil {
			if err := also(tx); err != nil {
				return err
			}
		}
		_, err = tx.Exec(ctx, `INSERT INTO audit_log (actor_id, action, target_type, target_id, detail)
			VALUES ((SELECT id FROM users WHERE handle = 'local'), $1, $2, $3, $4)`,
			n.Kind, n.TargetType, n.TargetID, request)
		return err
	})
	return op, classify(err)
}

func (s *Store) GetOperation(ctx context.Context, id uuid.UUID) (Operation, error) {
	if err := s.check(); err != nil {
		return Operation{}, err
	}
	op, err := scanOperation(s.pool.QueryRow(ctx, `SELECT `+operationColumns+` FROM operations WHERE id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return op, apperr.NotFound("Operation")
	}
	return op, classify(err)
}

// ClaimOperation takes the oldest runnable operation, including one whose
// worker died. It returns false when there is nothing to do.
func (s *Store) ClaimOperation(ctx context.Context, lease time.Duration) (Operation, bool, error) {
	if err := s.check(); err != nil {
		return Operation{}, false, err
	}
	op, err := scanOperation(s.pool.QueryRow(ctx, `
		UPDATE operations SET state = 'running', attempts = attempts + 1, lease_until = now() + $1
		WHERE id = (SELECT id FROM operations
			WHERE state IN ('queued', 'running') AND (lease_until IS NULL OR lease_until < now())
			ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED)
		RETURNING `+operationColumns, lease))
	if errors.Is(err, pgx.ErrNoRows) {
		return op, false, nil
	}
	return op, err == nil, classify(err)
}

// RetryOperation returns an operation to the queue. Matching on attempts means
// a worker that lost its lease cannot overwrite its successor's result.
func (s *Store) RetryOperation(ctx context.Context, op Operation, after time.Duration) error {
	_, err := s.pool.Exec(ctx, `UPDATE operations SET state = 'queued', lease_until = now() + $3
		WHERE id = $1 AND attempts = $2 AND state = 'running'`, op.Id, op.Attempts, after)
	return classify(err)
}

// FinishOperation records the outcome. It returns false if the lease was lost.
func (s *Store) FinishOperation(ctx context.Context, op Operation, problem *api.Problem) (Operation, bool, error) {
	state := api.OperationStateSucceeded
	var detail []byte
	if problem != nil {
		state = api.OperationStateFailed
		var err error
		if detail, err = json.Marshal(problem); err != nil {
			return op, false, err
		}
	}
	done, err := scanOperation(s.pool.QueryRow(ctx, `
		UPDATE operations SET state = $3, error = $4, finished_at = now(), lease_until = NULL
		WHERE id = $1 AND attempts = $2 AND state = 'running'
		RETURNING `+operationColumns, op.Id, op.Attempts, state, detail))
	if errors.Is(err, pgx.ErrNoRows) {
		return op, false, nil
	}
	return done, err == nil, classify(err)
}
