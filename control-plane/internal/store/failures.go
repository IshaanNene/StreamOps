package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/pipeline"
)

// MaxPayload is the largest event that is copied into the database.
const MaxPayload = 256 << 10

// Ref names a failure: the original event and the node it failed at.
type Ref struct {
	Topic     string
	Partition int32
	Offset    int64
	Node      string
}

// Origin is how the runner writes the event's coordinates.
func (r Ref) Origin() string { return fmt.Sprintf("%s:%d:%d", r.Topic, r.Partition, r.Offset) }

// ParseOrigin reads coordinates back. A topic name cannot contain a colon.
func ParseOrigin(origin, node string) (Ref, bool) {
	part := strings.Split(origin, ":")
	if len(part) != 3 {
		return Ref{}, false
	}
	p, err1 := strconv.ParseInt(part[1], 10, 32)
	o, err2 := strconv.ParseInt(part[2], 10, 64)
	return Ref{part[0], int32(p), o, node}, err1 == nil && err2 == nil
}

// refs turns references into one array for each column.
func refs[T any](all []T, ref func(T) Ref) []any {
	topics, partitions, offsets, nodes := make([]string, len(all)), make([]int32, len(all)), make([]int64, len(all)), make([]string, len(all))
	for i, x := range all {
		r := ref(x)
		topics[i], partitions[i], offsets[i], nodes[i] = r.Topic, r.Partition, r.Offset, r.Node
	}
	return []any{topics, partitions, offsets, nodes}
}

type Header struct {
	Key   string `json:"key"`
	Value []byte `json:"value"`
}

// NewFailure is one failure as the runner reported it.
type NewFailure struct {
	VersionID   uuid.UUID
	Node        string
	Blocking    bool
	EventID     string
	TraceID     *string
	Topic       string
	Partition   int32
	Offset      int64
	At          time.Time // of the event
	Key, Value  []byte
	Size        *int // of the value, even if it is too large to keep
	Headers     []Header
	Class       string
	Message     string
	Fingerprint string
	FailedAt    time.Time
	// Where the failed copy is. Unset for a blocking failure, which has none.
	DLQPartition *int32
	DLQOffset    *int64
	// Set if the event failed while it was replayed.
	ReplayID   *uuid.UUID
	ReplayNode string
	// Passed means that it got past the node it had failed at before.
	Passed bool
}

// Only a newer failure changes a row, so reading a dead letter topic again is
// harmless. The same version failing the same event again is Flink repeating
// work after a crash and not a second failure, unless the job is stuck on it.
const upsertFailure = `
INSERT INTO failed_events AS f (pipeline_id, first_version_id, last_version_id, node_id, disposition, event_id, trace_id,
	source_topic, source_partition, source_offset, source_ts, key, payload, payload_size, headers,
	error_class, error_message, fingerprint, first_failed_at, last_failed_at, dlq_partition, dlq_offset)
SELECT v.pipeline_id, v.id, v.id, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $18, $19, $20
FROM pipeline_versions v WHERE v.pipeline_id = $1 AND v.id = $2
ON CONFLICT (pipeline_id, source_topic, source_partition, source_offset, node_id) DO UPDATE SET
	last_version_id = excluded.last_version_id, error_class = excluded.error_class, error_message = excluded.error_message,
	fingerprint = excluded.fingerprint, last_failed_at = excluded.last_failed_at,
	dlq_partition = COALESCE(excluded.dlq_partition, f.dlq_partition), dlq_offset = COALESCE(excluded.dlq_offset, f.dlq_offset),
	failure_count = f.failure_count + CASE WHEN excluded.disposition = 'blocking' OR f.last_version_id <> excluded.last_version_id THEN 1 ELSE 0 END,
	disposition = CASE WHEN f.status = 'replaying' THEN f.disposition ELSE excluded.disposition END,
	status = CASE WHEN f.status = 'replaying' THEN f.status ELSE 'open' END,
	resolved_at = NULL, discard_reason = NULL
WHERE excluded.last_failed_at > GREATEST(f.last_failed_at, f.resolved_at)`

// A replayed event that did not get past its node is the same failure again.
const replayFailedAgain = `
WITH item AS (
	UPDATE replay_items i SET state = 'failed_again', error = $7, updated_at = now()
	FROM replays r, failed_events f
	WHERE r.id = $1 AND r.pipeline_id = $2 AND i.replay_id = r.id AND f.id = i.failed_event_id
		AND f.source_topic = $3 AND f.source_partition = $4 AND f.source_offset = $5 AND f.node_id = $6
		AND i.state IN ('queued', 'produced', 'unconfirmed', 'cancelled')
	RETURNING i.failed_event_id)
UPDATE failed_events f SET status = 'open', resolved_at = NULL, failure_count = failure_count + 1, last_failed_at = GREATEST(last_failed_at, $8),
	last_version_id = COALESCE((SELECT id FROM pipeline_versions WHERE id = $9 AND pipeline_id = $2), last_version_id),
	error_class = $10, error_message = $7, fingerprint = $11, dlq_partition = $12, dlq_offset = $13
FROM item WHERE f.id = item.failed_event_id`

const replayFailedLater = `
WITH item AS (
	UPDATE replay_items i SET state = 'failed_later', error = $7, updated_at = now()
	FROM replays r, failed_events f
	WHERE r.id = $1 AND r.pipeline_id = $2 AND i.replay_id = r.id AND f.id = i.failed_event_id
		AND f.source_topic = $3 AND f.source_partition = $4 AND f.source_offset = $5 AND f.node_id = $6
		AND i.state IN ('queued', 'produced', 'unconfirmed', 'cancelled')
	RETURNING i.failed_event_id)
UPDATE failed_events f SET status = 'resolved', resolved_at = now() FROM item WHERE f.id = item.failed_event_id`

func (f NewFailure) queue(b *pgx.Batch, pipelineID uuid.UUID) error {
	headers, err := json.Marshal(append([]Header{}, f.Headers...))
	if err != nil {
		return err
	}
	disposition, value := api.DeadLetter, f.Value
	if f.Blocking {
		disposition = api.Blocking
	}
	if len(value) > MaxPayload {
		value = nil
	}
	if f.ReplayID != nil {
		at := []any{*f.ReplayID, pipelineID, f.Topic, f.Partition, f.Offset, f.ReplayNode}
		if !f.Passed {
			message := f.Message
			if f.Node != f.ReplayNode {
				message = f.Node + ", an earlier step: " + message
			}
			b.Queue(replayFailedAgain, append(at, message, f.FailedAt, f.VersionID, f.Class, f.Fingerprint, f.DLQPartition, f.DLQOffset)...)
			return nil
		}
		b.Queue(replayFailedLater, append(at, f.Node+": "+f.Message)...)
	}
	b.Queue(upsertFailure, pipelineID, f.VersionID, f.Node, disposition, f.EventID, f.TraceID, f.Topic, f.Partition, f.Offset, f.At,
		f.Key, value, f.Size, headers, f.Class, f.Message, f.Fingerprint, f.FailedAt, f.DLQPartition, f.DLQOffset)
	return nil
}

// RecordFailures stores failures in one transaction. If the database refuses one
// of them, it is logged and left in the dead letter topic, because the ones
// after it must not wait for ever.
func (s *Store) RecordFailures(ctx context.Context, pipelineID uuid.UUID, all []NewFailure) error {
	if err := s.check(); err != nil {
		return err
	}
	err := s.recordFailures(ctx, pipelineID, all)
	if err == nil || len(all) == 0 || ctx.Err() != nil || apperr.From(err).Code == apperr.CodeUnavailable {
		return err
	}
	if len(all) == 1 {
		slog.Error("a failed event cannot be recorded", "pipeline", pipelineID, "topic", all[0].Topic, "partition", all[0].Partition, "offset", all[0].Offset, "error", err)
		return nil
	}
	half := len(all) / 2
	if err := s.RecordFailures(ctx, pipelineID, all[:half]); err != nil {
		return err
	}
	return s.RecordFailures(ctx, pipelineID, all[half:])
}

func (s *Store) recordFailures(ctx context.Context, pipelineID uuid.UUID, all []NewFailure) error {
	b := &pgx.Batch{}
	for _, f := range all {
		if err := f.queue(b, pipelineID); err != nil {
			return err
		}
	}
	return classify(pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error { return tx.SendBatch(ctx, b).Close() }))
}

// Deployed is a pipeline that has run, so it may have failures.
type Deployed struct {
	ID       uuid.UUID
	Slug     string
	Blocking bool // it has an open blocking failure
}

func (s *Store) Deployed(ctx context.Context) ([]Deployed, error) {
	if err := s.check(); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT p.id, p.slug,
		EXISTS (SELECT FROM failed_events f WHERE f.pipeline_id = p.id AND f.status = 'open' AND f.disposition = 'blocking')
		FROM pipelines p WHERE EXISTS (SELECT FROM deployments d WHERE d.pipeline_id = p.id)`)
	if err != nil {
		return nil, classify(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Deployed, error) {
		var d Deployed
		return d, r.Scan(&d.ID, &d.Slug, &d.Blocking)
	})
	return out, classify(err)
}

// BlockedTopics returns the source topics with open blocking failures.
func (s *Store) BlockedTopics(ctx context.Context, pipelineID uuid.UUID) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT DISTINCT source_topic FROM failed_events
		WHERE pipeline_id = $1 AND status = 'open' AND disposition = 'blocking'`, pipelineID)
	if err != nil {
		return nil, classify(err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	return out, classify(err)
}

// ResolveBlocking closes blocking failures that the pipeline has got past.
func (s *Store) ResolveBlocking(ctx context.Context, pipelineID uuid.UUID, topic string, committed map[int32]int64) (int64, error) {
	partitions, offsets := columns(committed)
	tag, err := s.pool.Exec(ctx, `UPDATE failed_events f SET status = 'resolved', resolved_at = now()
		FROM unnest($3::integer[], $4::bigint[]) AS c (partition, committed)
		WHERE f.pipeline_id = $1 AND f.source_topic = $2 AND f.status = 'open' AND f.disposition = 'blocking'
			AND f.source_partition = c.partition AND f.source_offset < c.committed`, pipelineID, topic, partitions, offsets)
	return tag.RowsAffected(), classify(err)
}

func columns(at map[int32]int64) (partitions []int32, offsets []int64) {
	for p, o := range at {
		partitions, offsets = append(partitions, p), append(offsets, o)
	}
	return partitions, offsets
}

func statuses(f api.FailureFilter) []string {
	if f == api.FailureFilterOpen || f == "" {
		return []string{"open", "replaying"}
	}
	return []string{string(f)}
}

func (s *Store) FailureGroups(ctx context.Context, pipelineID uuid.UUID, filter api.FailureFilter) ([]api.FailureGroup, error) {
	if _, err := s.GetPipeline(ctx, pipelineID); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
		WITH g AS (
			SELECT fingerprint, count(*) n, count(*) FILTER (WHERE status = 'replaying') replaying, min(first_failed_at) first, max(last_failed_at) last
			FROM failed_events WHERE pipeline_id = $1 AND status = ANY($2) GROUP BY fingerprint ORDER BY last DESC LIMIT 200)
		SELECT g.fingerprint, f.node_id, f.disposition, f.error_class, f.error_message, g.n, g.replaying, g.first, g.last, v.version
		FROM g CROSS JOIN LATERAL (SELECT * FROM failed_events f WHERE f.pipeline_id = $1 AND f.status = ANY($2) AND f.fingerprint = g.fingerprint
			ORDER BY f.disposition, f.last_failed_at DESC LIMIT 1) f JOIN pipeline_versions v ON v.id = f.last_version_id
		ORDER BY f.disposition, g.last DESC, g.fingerprint`, pipelineID, statuses(filter))
	if err != nil {
		return nil, classify(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (api.FailureGroup, error) {
		var g api.FailureGroup
		return g, r.Scan(&g.Fingerprint, &g.NodeId, &g.Disposition, &g.ErrorClass, &g.ErrorMessage, &g.Count, &g.Replaying, &g.FirstFailedAt, &g.LastFailedAt, &g.LastVersion)
	})
	return out, classify(err)
}

const failureColumns = `f.id, f.pipeline_id, f.node_id, f.disposition, f.status, f.event_id, f.trace_id, f.source_topic, f.source_partition,
	f.source_offset, f.source_ts, f.error_class, f.error_message, f.fingerprint, f.failure_count, f.first_failed_at, f.last_failed_at,
	(SELECT version FROM pipeline_versions WHERE id = f.first_version_id), (SELECT version FROM pipeline_versions WHERE id = f.last_version_id),
	f.resolved_at, f.discard_reason`

func scanFailure(r pgx.Row, more ...any) (api.Failure, error) {
	var f api.Failure
	err := r.Scan(append([]any{&f.Id, &f.PipelineId, &f.NodeId, &f.Disposition, &f.Status, &f.EventId, &f.TraceId, &f.SourceTopic, &f.SourcePartition,
		&f.SourceOffset, &f.SourceTs, &f.ErrorClass, &f.ErrorMessage, &f.Fingerprint, &f.FailureCount, &f.FirstFailedAt, &f.LastFailedAt,
		&f.FirstVersion, &f.LastVersion, &f.ResolvedAt, &f.DiscardReason}, more...)...)
	return f, err
}

// ListFailures returns the most recent first. The cursor is the last row's time and ID.
func (s *Store) ListFailures(ctx context.Context, pipelineID uuid.UUID, filter api.FailureFilter, fingerprint, cursor *string, limit int) ([]api.Failure, error) {
	if _, err := s.GetPipeline(ctx, pipelineID); err != nil {
		return nil, err
	}
	var before *time.Time
	var id *uuid.UUID
	if cursor != nil {
		at, last, _ := strings.Cut(*cursor, "_")
		t, err1 := time.Parse(time.RFC3339Nano, at)
		u, err2 := uuid.Parse(last)
		if err1 != nil || err2 != nil {
			return nil, apperr.Invalid("cursor", "Use next_cursor from the page before.")
		}
		before, id = &t, &u
	}
	rows, err := s.pool.Query(ctx, `SELECT `+failureColumns+` FROM failed_events f
		WHERE f.pipeline_id = $1 AND f.status = ANY($2) AND ($3::text IS NULL OR f.fingerprint = $3)
			AND ($4::timestamptz IS NULL OR (f.last_failed_at, f.id) < ($4, $5::uuid))
		ORDER BY f.last_failed_at DESC, f.id DESC LIMIT $6`, pipelineID, statuses(filter), fingerprint, before, id, limit)
	if err != nil {
		return nil, classify(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (api.Failure, error) { return scanFailure(r) })
	return out, classify(err)
}

// FailureCursor points after a failure.
func FailureCursor(f api.Failure) string {
	return f.LastFailedAt.UTC().Format(time.RFC3339Nano) + "_" + f.Id.String()
}

// Content is an event as it was read from Kafka.
type Content struct {
	Key, Payload []byte
	Size         *int // nil for a null value
	Headers      []Header
	DLQTopic     string
	DLQPartition *int32
	DLQOffset    *int64
}

// Missing reports whether the payload was too large to keep.
func (c Content) Missing() bool { return c.Payload == nil && c.Size != nil }

func (s *Store) GetFailure(ctx context.Context, id uuid.UUID) (api.Failure, Content, []api.ReplayAttempt, error) {
	var c Content
	if err := s.check(); err != nil {
		return api.Failure{}, c, nil, err
	}
	var headers []byte
	var slug string
	f, err := scanFailure(s.pool.QueryRow(ctx, `SELECT `+failureColumns+`, f.key, f.payload, f.payload_size, f.headers, f.dlq_partition, f.dlq_offset, p.slug
		FROM failed_events f JOIN pipelines p ON p.id = f.pipeline_id WHERE f.id = $1`, id),
		&c.Key, &c.Payload, &c.Size, &headers, &c.DLQPartition, &c.DLQOffset, &slug)
	if errors.Is(err, pgx.ErrNoRows) {
		return f, c, nil, apperr.NotFound("Failure")
	}
	if err == nil {
		err = json.Unmarshal(headers, &c.Headers)
	}
	if err != nil {
		return f, c, nil, classify(err)
	}
	c.DLQTopic = pipeline.DeadLetterTopic(slug)
	rows, err := s.pool.Query(ctx, `SELECT r.id, v.version, i.state, i.error, i.updated_at
		FROM replay_items i JOIN replays r ON r.id = i.replay_id JOIN pipeline_versions v ON v.id = r.target_version_id
		WHERE i.failed_event_id = $1 AND r.state <> 'draft' ORDER BY r.id DESC LIMIT 50`, id)
	if err != nil {
		return f, c, nil, classify(err)
	}
	attempts, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (api.ReplayAttempt, error) {
		var a api.ReplayAttempt
		return a, r.Scan(&a.ReplayId, &a.Version, &a.State, &a.Error, &a.At)
	})
	return f, c, attempts, classify(err)
}

// match turns a selection into conditions on failed_events f. Its arguments start at $2.
func match(sel api.FailureSelection) (string, []any) {
	status := "open"
	if sel.Status != nil {
		status = string(*sel.Status)
	}
	where, args := ` f.status = $2`, []any{status}
	add := func(condition string, v any) {
		args = append(args, v)
		where += fmt.Sprintf(" AND "+condition, len(args)+1)
	}
	if sel.Ids != nil {
		add("f.id = ANY($%d)", *sel.Ids)
	}
	if sel.Fingerprints != nil {
		add("f.fingerprint = ANY($%d)", *sel.Fingerprints)
	}
	if sel.FailedAfter != nil {
		add("f.last_failed_at >= $%d", *sel.FailedAfter)
	}
	if sel.FailedBefore != nil {
		add("f.last_failed_at < $%d", *sel.FailedBefore)
	}
	return where, args
}

// Discard gives up on failures. It runs inside CreateOperation.
func Discard(ctx context.Context, tx pgx.Tx, req api.DiscardRequest) error {
	where, args := match(req.Selection)
	args = append([]any{req.PipelineId}, args...)
	tag, err := tx.Exec(ctx, fmt.Sprintf(`UPDATE failed_events f SET status = 'discarded', resolved_at = now(), discard_reason = $%d
		WHERE f.pipeline_id = $1 AND f.status = 'open' AND`, len(args)+1)+where, append(args, req.Reason)...)
	if err == nil && tag.RowsAffected() == 0 {
		return apperr.Conflict("There is nothing to discard. No open failure matches.")
	}
	return err
}
