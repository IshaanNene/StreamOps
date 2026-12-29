// Package sinkdb reads which tables a PostgreSQL sink can write to, and what it
// wrote about replayed events.
package sinkdb

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
)

type Catalog struct {
	url, passwordFile string
}

// New does not connect. The password is read from the file on each use, because
// Compose creates it while the control plane may already be running.
func New(url, passwordFile string) *Catalog { return &Catalog{url, passwordFile} }

func (c *Catalog) connect(ctx context.Context) (*pgx.Conn, error) {
	cfg, err := pgx.ParseConfig(c.url)
	if err != nil {
		return nil, errors.New("STREAMOPS_SINK_DATABASE_URL is not a valid address")
	}
	if c.passwordFile != "" {
		b, err := os.ReadFile(c.passwordFile)
		if err != nil {
			return nil, err
		}
		cfg.Password = strings.TrimSpace(string(b))
	}
	cfg.ConnectTimeout = 2 * time.Second
	return pgx.ConnectConfig(ctx, cfg)
}

const tables = `
SELECT c.relname,
  ARRAY(SELECT a.attname::text FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' ORDER BY a.attnum),
  ARRAY(SELECT format_type(a.atttypid, a.atttypmod) FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' ORDER BY a.attnum),
  ARRAY(SELECT a.attnotnull AND NOT a.atthasdef AND a.attidentity = '' FROM pg_attribute a WHERE a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped AND a.attgenerated = '' ORDER BY a.attnum),
  COALESCE((SELECT json_agg(ARRAY(SELECT a.attname FROM unnest(i.indkey[0:i.indnkeyatts-1]) k JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum = k))
    FROM pg_index i WHERE i.indrelid = c.oid AND i.indisunique AND i.indisvalid AND i.indpred IS NULL AND i.indexprs IS NULL), '[]')
FROM pg_class c
WHERE c.relnamespace = 'public'::regnamespace AND c.relkind IN ('r', 'p') AND c.relname NOT LIKE 'streamops\_%'
  AND has_table_privilege(c.oid, 'INSERT, UPDATE')
ORDER BY c.relname`

func (c *Catalog) Tables(ctx context.Context) ([]api.SinkTable, error) {
	conn, err := c.connect(ctx)
	if err != nil {
		return nil, apperr.Unavailable("sink database", err)
	}
	defer conn.Close(context.WithoutCancel(ctx))
	rows, err := conn.Query(ctx, tables)
	if err != nil {
		return nil, apperr.Unavailable("sink database", err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (api.SinkTable, error) {
		t := api.SinkTable{Columns: []api.SinkColumn{}}
		var names, types []string
		var required []bool
		if err := r.Scan(&t.Name, &names, &types, &required, &t.Keys); err != nil {
			return t, err
		}
		found := map[string]string{}
		for i := range names {
			t.Columns = append(t.Columns, api.SinkColumn{Name: names[i], Type: types[i], Required: required[i]})
			found[names[i]] = types[i]
		}
		if found["event_id"] != "text" || found["event_ts"] != "timestamp with time zone" {
			why := fmt.Sprintf("%s needs the columns event_id (text) and event_ts (timestamptz), which keep repeated and late events from doing harm.", t.Name)
			t.Problem = &why
		}
		return t, nil
	})
	if err != nil {
		return nil, apperr.Unavailable("sink database", err)
	}
	return out, nil
}

// Outcomes reads the ledger that the sink keeps in the same transaction as the
// rows. It returns the outcome at each sink node, for each event that has one.
func (c *Catalog) Outcomes(ctx context.Context, replay uuid.UUID, origins []string) (map[string]map[string]string, error) {
	conn, err := c.connect(ctx)
	if err != nil {
		return nil, apperr.Unavailable("sink database", err)
	}
	defer conn.Close(context.WithoutCancel(ctx))
	rows, err := conn.Query(ctx, `SELECT origin, node_id, outcome FROM streamops_replay_ledger WHERE replay_id = $1 AND origin = ANY($2)`, replay, origins)
	if err != nil {
		return nil, apperr.Unavailable("sink database", err)
	}
	out := map[string]map[string]string{}
	var origin, node, outcome string
	_, err = pgx.ForEachRow(rows, []any{&origin, &node, &outcome}, func() error {
		if out[origin] == nil {
			out[origin] = map[string]string{}
		}
		out[origin][node] = outcome
		return nil
	})
	if err != nil {
		return nil, apperr.Unavailable("sink database", err)
	}
	return out, nil
}
