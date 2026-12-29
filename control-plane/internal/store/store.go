// Package store is the control database: desired state, history and evidence.
package store

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
)

const service = "postgres"

//go:embed migrations/*.sql
var migrations embed.FS

type Store struct {
	pool  *pgxpool.Pool
	ready atomic.Bool
}

// Open does not connect. Call MigrateUntilReady to prepare the schema.
func Open(url string) (*Store, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse database URL: %w", err)
	}
	cfg.MaxConns = 10
	cfg.ConnConfig.ConnectTimeout = 2 * time.Second
	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		return nil, err
	}
	return &Store{pool: pool}, nil
}

func (s *Store) Close() { s.pool.Close() }

// MigrateUntilReady retries until the schema is current, so the control plane
// can start before PostgreSQL and report it as down in the meantime.
func (s *Store) MigrateUntilReady(ctx context.Context) error {
	for {
		err := s.Migrate(ctx)
		if err == nil {
			s.ready.Store(true)
			return nil
		}
		if apperr.From(err).Code != apperr.CodeUnavailable {
			return err
		}
		slog.Warn("waiting for postgres", "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second):
		}
	}
}

// Migrate applies new migrations in file order. An advisory lock keeps two
// control planes from migrating at once.
func (s *Store) Migrate(ctx context.Context) error {
	files, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		return err
	}
	return classify(pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock(7263541)`); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
			name text PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())`); err != nil {
			return err
		}
		for _, f := range files {
			name := strings.TrimPrefix(f, "migrations/")
			tag, err := tx.Exec(ctx, `INSERT INTO schema_migrations (name) VALUES ($1) ON CONFLICT DO NOTHING`, name)
			if err != nil {
				return err
			}
			if tag.RowsAffected() == 0 {
				continue
			}
			sql, err := migrations.ReadFile(f)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(ctx, string(sql)); err != nil {
				return fmt.Errorf("migration %s: %w", name, err)
			}
			slog.Info("applied migration", "name", name)
		}
		return nil
	}))
}

// Ping returns the server version.
func (s *Store) Ping(ctx context.Context) (string, error) {
	var v string
	err := s.pool.QueryRow(ctx, `SHOW server_version`).Scan(&v)
	v, _, _ = strings.Cut(v, " ")
	return v, classify(err)
}

func (s *Store) check() error {
	if !s.ready.Load() {
		return apperr.Unavailable(service, errors.New("the schema is not ready yet"))
	}
	return nil
}

// classify separates "PostgreSQL is unreachable" from "the query is wrong".
func classify(err error) error {
	if err == nil {
		return nil
	}
	var known *apperr.Error
	if errors.As(err, &known) || errors.Is(err, pgx.ErrNoRows) || errors.Is(err, context.Canceled) {
		return err
	}
	var pg *pgconn.PgError
	if errors.As(err, &pg) {
		switch pg.Code[:2] {
		case "08", "40", "53", "57": // connection, deadlock, resources, operator intervention
			return apperr.Unavailable(service, err)
		}
		return err
	}
	return apperr.Unavailable(service, err)
}
