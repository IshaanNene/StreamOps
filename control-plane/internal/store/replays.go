package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/pipeline"
)

const maxReplay = 50_000 // events in one replay

// notReplayed puts failures back as they were: open, or resolved if the replay
// was sending fixed events again.
const notReplayed = `UPDATE failed_events f SET status = COALESCE(r.selection ->> 'status', 'open'),
		resolved_at = CASE WHEN r.selection ->> 'status' = 'resolved' THEN now() END
	FROM item JOIN replays r ON r.id = item.replay_id WHERE f.id = item.failed_event_id`

// Selected is one failed event that a dry run looks at.
type Selected struct {
	ID uuid.UUID
	Ref
	Version uuid.UUID // that failed it last
	Content
}

// SelectFailures calls fn for each failure in the order it will be sent, and
// reports how many more there are than one replay can hold. Blocking failures
// are refused when they were asked for and left out otherwise.
func (s *Store) SelectFailures(ctx context.Context, p api.Pipeline, sel api.FailureSelection, fn func(Selected) error) (leftOut int, err error) {
	if err := s.check(); err != nil {
		return 0, err
	}
	where, args := match(sel)
	args = append([]any{p.Id}, args...)
	var total, blocking int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE f.disposition = 'dead_letter'), count(*) FILTER (WHERE f.disposition = 'blocking')
		FROM failed_events f WHERE f.pipeline_id = $1 AND`+where, args...).Scan(&total, &blocking); err != nil {
		return 0, classify(err)
	}
	if blocking > 0 && (sel.Ids != nil || sel.Fingerprints != nil) {
		return 0, apperr.Conflict("The pipeline is stopped on this event. Deploy a fix, and Flink reads it again by itself. Replaying it as well would process it twice.")
	}
	if total == 0 {
		return 0, apperr.Conflict("There is nothing to replay. No failure matches.")
	}
	rows, err := s.pool.Query(ctx, `SELECT f.id, f.node_id, f.source_topic, f.source_partition, f.source_offset, f.last_version_id, f.payload, f.payload_size, f.dlq_partition, f.dlq_offset
		FROM failed_events f WHERE f.pipeline_id = $1 AND f.disposition = 'dead_letter' AND`+where+fmt.Sprintf(`
		ORDER BY f.source_topic, f.source_partition, f.source_offset, f.id LIMIT %d`, maxReplay), args...)
	if err != nil {
		return 0, classify(err)
	}
	defer rows.Close()
	for rows.Next() {
		f := Selected{Content: Content{DLQTopic: pipeline.DeadLetterTopic(p.Slug)}}
		if err := rows.Scan(&f.ID, &f.Node, &f.Topic, &f.Partition, &f.Offset, &f.Version, &f.Payload, &f.Size, &f.DLQPartition, &f.DLQOffset); err != nil {
			return 0, classify(err)
		}
		if err := fn(f); err != nil {
			return 0, err
		}
	}
	return max(0, total-maxReplay), classify(rows.Err())
}

// NewItem is an event that a replay will send, and the sinks it should reach.
type NewItem struct {
	FailureID uuid.UUID
	Sinks     []string
}

// CreateReplay stores a draft. Drafts that nobody started are removed after a day.
func (s *Store) CreateReplay(ctx context.Context, req api.CreateReplayRequest, rate int, pre api.ReplayPreflight, items []NewItem) (api.Replay, error) {
	if err := s.check(); err != nil {
		return api.Replay{}, err
	}
	var id uuid.UUID
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `DELETE FROM replays WHERE state = 'draft' AND created_at < now() - interval '1 day'`); err != nil {
			return err
		}
		selection, err := json.Marshal(req.Selection)
		if err != nil {
			return err
		}
		preflight, err := json.Marshal(pre)
		if err != nil {
			return err
		}
		if err := tx.QueryRow(ctx, `INSERT INTO replays (pipeline_id, target_version_id, selection, preflight, rate_per_second, requested_by)
			VALUES ($1, $2, $3, $4, $5, (SELECT id FROM users WHERE handle = 'local')) RETURNING id`,
			req.PipelineId, req.TargetVersionId, selection, preflight, rate).Scan(&id); err != nil {
			return err
		}
		_, err = tx.CopyFrom(ctx, pgx.Identifier{"replay_items"}, []string{"replay_id", "failed_event_id", "pipeline_id", "position", "sinks"},
			pgx.CopyFromSlice(len(items), func(i int) ([]any, error) {
				return []any{id, items[i].FailureID, req.PipelineId, i, append([]string{}, items[i].Sinks...)}, nil
			}))
		return err
	})
	if err != nil {
		return api.Replay{}, classify(err)
	}
	return s.GetReplay(ctx, id)
}

const replayColumns = `r.id, r.pipeline_id, p.name, r.target_version_id, v.version, r.state, r.waiting_for, r.selection, r.rate_per_second,
	COALESCE(r.preflight, '{}'), (SELECT COALESCE(json_object_agg(state, n), '{}') FROM (SELECT state, count(*) n FROM replay_items WHERE replay_id = r.id GROUP BY state) c),
	r.created_at, r.started_at, r.cancelled_at, r.ended_at`

const replayTables = ` FROM replays r JOIN pipelines p ON p.id = r.pipeline_id JOIN pipeline_versions v ON v.id = r.target_version_id `

func scanReplay(row pgx.Row, more ...any) (api.Replay, error) {
	var r api.Replay
	var selection, preflight, counts []byte
	err := row.Scan(append([]any{&r.Id, &r.PipelineId, &r.PipelineName, &r.TargetVersionId, &r.TargetVersion, &r.State, &r.WaitingFor, &selection, &r.RatePerSecond,
		&preflight, &counts, &r.CreatedAt, &r.StartedAt, &r.CancelledAt, &r.EndedAt}, more...)...)
	if err == nil {
		err = errors.Join(json.Unmarshal(selection, &r.Selection), json.Unmarshal(preflight, &r.Preflight), json.Unmarshal(counts, &r.Counts))
	}
	return r, err
}

func (s *Store) GetReplay(ctx context.Context, id uuid.UUID) (api.Replay, error) {
	if err := s.check(); err != nil {
		return api.Replay{}, err
	}
	r, err := scanReplay(s.pool.QueryRow(ctx, `SELECT `+replayColumns+replayTables+`WHERE r.id = $1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return r, apperr.NotFound("Replay")
	}
	return r, classify(err)
}

func (s *Store) ListReplays(ctx context.Context, pipelineID uuid.UUID, cursor *uuid.UUID, limit int) ([]api.Replay, error) {
	if _, err := s.GetPipeline(ctx, pipelineID); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT `+replayColumns+replayTables+`WHERE r.pipeline_id = $1 AND r.started_at IS NOT NULL AND ($2::uuid IS NULL OR r.id < $2)
		ORDER BY r.id DESC LIMIT $3`, pipelineID, cursor, limit)
	if err != nil {
		return nil, classify(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (api.Replay, error) { return scanReplay(r) })
	return out, classify(err)
}

// ListReplayItems returns items in the order they are sent, after a position.
func (s *Store) ListReplayItems(ctx context.Context, id uuid.UUID, state *api.ReplayItemState, after, limit int) (items []api.ReplayItem, last int, err error) {
	if _, err := s.GetReplay(ctx, id); err != nil {
		return nil, 0, err
	}
	rows, err := s.pool.Query(ctx, `SELECT i.failed_event_id, f.event_id, f.node_id, f.source_topic, f.source_partition, f.source_offset, i.state, i.error, i.replay_offset, i.updated_at, i.position
		FROM replay_items i JOIN failed_events f ON f.id = i.failed_event_id
		WHERE i.replay_id = $1 AND ($2::text IS NULL OR i.state = $2) AND i.position > $3 ORDER BY i.position LIMIT $4`, id, state, after, limit)
	if err != nil {
		return nil, 0, classify(err)
	}
	items, err = pgx.CollectRows(rows, func(r pgx.CollectableRow) (api.ReplayItem, error) {
		var i api.ReplayItem
		return i, r.Scan(&i.FailureId, &i.EventId, &i.NodeId, &i.SourceTopic, &i.SourcePartition, &i.SourceOffset, &i.State, &i.Error, &i.ReplayOffset, &i.UpdatedAt, &last)
	})
	return items, last, classify(err)
}

func lockReplay(ctx context.Context, tx pgx.Tx, id uuid.UUID) (pipelineID uuid.UUID, state string, err error) {
	if err = tx.QueryRow(ctx, `SELECT pipeline_id FROM replays WHERE id = $1`, id).Scan(&pipelineID); err == nil {
		if _, _, err = lockPipeline(ctx, tx, pipelineID); err == nil {
			err = tx.QueryRow(ctx, `SELECT state FROM replays WHERE id = $1 FOR UPDATE`, id).Scan(&state)
		}
	}
	if errors.Is(err, pgx.ErrNoRows) {
		err = apperr.NotFound("Replay")
	}
	return pipelineID, state, err
}

// StartReplay runs inside CreateOperation. Failures that were fixed, discarded
// or taken by another replay since the dry run are left out.
func StartReplay(ctx context.Context, tx pgx.Tx, id uuid.UUID) error {
	pipelineID, state, err := lockReplay(ctx, tx, id)
	if err != nil {
		return err
	}
	if state != "draft" {
		return apperr.Conflict("This replay has already been started.")
	}
	var version int
	var running, busy bool
	if err := tx.QueryRow(ctx, `SELECT v.version,
			EXISTS (SELECT FROM deployments d JOIN pipelines p ON p.id = d.pipeline_id
				WHERE d.pipeline_id = r.pipeline_id AND d.version_id = r.target_version_id AND d.state = 'running' AND p.desired_state = 'running' AND p.desired_version_id = d.version_id),
			EXISTS (SELECT FROM replays o WHERE o.pipeline_id = r.pipeline_id AND o.state IN ('producing', 'verifying'))
		FROM replays r JOIN pipeline_versions v ON v.id = r.target_version_id WHERE r.id = $1`, id).Scan(&version, &running, &busy); err != nil {
		return err
	}
	if busy {
		return apperr.Conflict("Another replay of this pipeline is still running. Wait for it to finish or cancel it.")
	}
	if !running {
		return apperr.Conflict(fmt.Sprintf("Version %d is not running. Deploy it first, so that the events go through the version that was checked.", version))
	}
	// Taking the rows in one order means that two transactions cannot deadlock over them.
	if _, err := tx.Exec(ctx, `SELECT FROM failed_events WHERE id IN (SELECT failed_event_id FROM replay_items WHERE replay_id = $1) ORDER BY id FOR UPDATE`, id); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE replay_items i SET state = 'cancelled', error = 'It was ' || f.status || ' after the dry run.', updated_at = now()
		FROM failed_events f, replays r WHERE i.replay_id = $1 AND r.id = i.replay_id AND f.id = i.failed_event_id
			AND (f.status <> COALESCE(r.selection ->> 'status', 'open') OR f.disposition <> 'dead_letter')`, id); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE failed_events f SET status = 'replaying', resolved_at = NULL FROM replay_items i
		WHERE i.replay_id = $1 AND i.state = 'queued' AND f.id = i.failed_event_id AND f.pipeline_id = $2`, id, pipelineID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return apperr.Conflict("There is nothing left to send. Check the events again.")
	}
	_, err = tx.Exec(ctx, `UPDATE replays SET state = 'producing', started_at = now() WHERE id = $1`, id)
	return err
}

// CancelReplay runs inside CreateOperation. What was already sent is still
// followed to its outcome, because it cannot be taken back.
func CancelReplay(ctx context.Context, tx pgx.Tx, id uuid.UUID) error {
	_, state, err := lockReplay(ctx, tx, id)
	switch {
	case err != nil:
		return err
	case state == "draft":
		_, err = tx.Exec(ctx, `DELETE FROM replays WHERE id = $1`, id)
		return err
	case state != "producing" && state != "verifying":
		return apperr.Conflict("This replay has already ended.")
	}
	if _, err := tx.Exec(ctx, `UPDATE replays SET state = 'verifying', cancelled_at = COALESCE(cancelled_at, now()) WHERE id = $1`, id); err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `WITH item AS (UPDATE replay_items SET state = 'cancelled', error = 'Not sent, because the replay was cancelled.', updated_at = now()
			WHERE replay_id = $1 AND state = 'queued' RETURNING replay_id, failed_event_id) `+notReplayed, id)
	return err
}

// ActiveReplay is a replay that is being sent or followed.
type ActiveReplay struct {
	api.Replay
	Slug string
	Spec pipeline.Spec
	// Offsets says where to read each topic from next. The replay topic's stay as
	// they were before the first event was sent.
	Offsets map[string]map[int32]int64
	// Running means that the pipeline processes events now, and OnTarget that it
	// does so with the version that was checked.
	Running, OnTarget bool
	// Since is when something last happened, for the timeout.
	Since time.Time
}

func (s *Store) ActiveReplays(ctx context.Context) ([]uuid.UUID, error) {
	if err := s.check(); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT id FROM replays WHERE state IN ('producing', 'verifying')`)
	if err != nil {
		return nil, classify(err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	return out, classify(err)
}

func (s *Store) ActiveReplay(ctx context.Context, id uuid.UUID) (ActiveReplay, error) {
	var a ActiveReplay
	var spec, offsets []byte
	var err error
	a.Replay, err = scanReplay(s.pool.QueryRow(ctx, `SELECT `+replayColumns+`, p.slug, v.spec, r.sink_offsets, COALESCE(d.state = 'running', false), COALESCE(d.state = 'running' AND d.version_id = r.target_version_id, false),
			GREATEST(r.started_at, r.cancelled_at, d.state_at, (SELECT max(updated_at) FROM replay_items WHERE replay_id = r.id))`+replayTables+`
			LEFT JOIN deployments d ON d.pipeline_id = r.pipeline_id AND d.state IN ('starting', 'running', 'failing', 'stopping')
		WHERE r.id = $1`, id), &a.Slug, &spec, &offsets, &a.Running, &a.OnTarget, &a.Since)
	if err == nil {
		err = json.Unmarshal(spec, &a.Spec)
	}
	if err == nil && offsets != nil {
		err = json.Unmarshal(offsets, &a.Offsets)
	}
	return a, classify(err)
}

// SetReplayOffsets records where the topics ended before anything was sent.
func (s *Store) SetReplayOffsets(ctx context.Context, id uuid.UUID, offsets map[string]map[int32]int64) error {
	b, err := json.Marshal(offsets)
	if err == nil {
		_, err = s.pool.Exec(ctx, `UPDATE replays SET sink_offsets = $2 WHERE id = $1`, id, b)
	}
	return classify(err)
}

// SetReplayWaiting says why a replay is not moving. It reports whether that is news.
func (s *Store) SetReplayWaiting(ctx context.Context, id uuid.UUID, why string) (bool, error) {
	tag, err := s.pool.Exec(ctx, `UPDATE replays SET waiting_for = NULLIF($2, '') WHERE id = $1 AND COALESCE(waiting_for, '') <> $2`, id, why)
	return tag.RowsAffected() > 0, classify(err)
}

// Item is an event on its way.
type Item struct {
	Failure uuid.UUID
	Ref
	EventID string
	At      time.Time
	Sinks   []string
	Landed  []string
	Content
}

// NextItems returns the events to send next, in order.
func (s *Store) NextItems(ctx context.Context, a ActiveReplay, limit int) ([]Item, error) {
	rows, err := s.pool.Query(ctx, `SELECT i.failed_event_id, f.node_id, f.event_id, f.source_topic, f.source_partition, f.source_offset, f.source_ts,
			f.key, f.payload, f.payload_size, f.headers, f.dlq_partition, f.dlq_offset
		FROM replay_items i JOIN failed_events f ON f.id = i.failed_event_id
		WHERE i.replay_id = $1 AND i.state = 'queued' ORDER BY i.position LIMIT $2`, a.Id, limit)
	if err != nil {
		return nil, classify(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Item, error) {
		i := Item{Content: Content{DLQTopic: pipeline.DeadLetterTopic(a.Slug)}}
		var headers []byte
		err := r.Scan(&i.Failure, &i.Node, &i.EventID, &i.Topic, &i.Partition, &i.Offset, &i.At, &i.Key, &i.Payload, &i.Size, &headers, &i.DLQPartition, &i.DLQOffset)
		if err == nil {
			err = json.Unmarshal(headers, &i.Headers)
		}
		return i, err
	})
	return out, classify(err)
}

// Sent says where in the replay topic an event is.
type Sent struct {
	Ref
	At       int64
	InReplay int32 // the partition of the replay topic
}

// MarkProduced records what was sent, whatever has happened to the item since:
// it may have been cancelled, or its outcome may already be known.
func (s *Store) MarkProduced(ctx context.Context, a ActiveReplay, sent []Sent) error {
	partitions, offsets := make([]int32, len(sent)), make([]int64, len(sent))
	for i, x := range sent {
		partitions[i], offsets[i] = x.InReplay, x.At
	}
	args := append([]any{a.Id}, refs(sent, func(x Sent) Ref { return x.Ref })...)
	_, err := s.pool.Exec(ctx, `WITH sent AS (
			SELECT topic, partition, at, node, max(rp) rp, max(ro) ro
			FROM unnest($2::text[], $3::integer[], $4::bigint[], $5::text[], $6::integer[], $7::bigint[]) AS s (topic, partition, at, node, rp, ro) GROUP BY topic, partition, at, node),
		item AS (
			UPDATE replay_items i SET state = CASE WHEN i.state IN ('queued', 'cancelled') THEN 'produced' ELSE i.state END,
				error = CASE WHEN i.state IN ('queued', 'cancelled') THEN NULL ELSE i.error END,
				replay_partition = sent.rp, replay_offset = sent.ro, updated_at = now()
			FROM sent JOIN failed_events f ON f.pipeline_id = $8 AND f.source_topic = sent.topic AND f.source_partition = sent.partition
				AND f.source_offset = sent.at AND f.node_id = sent.node
			WHERE i.replay_id = $1 AND i.failed_event_id = f.id
			RETURNING i.failed_event_id, i.state)
		UPDATE failed_events f SET status = 'replaying', resolved_at = NULL FROM item
		WHERE f.id = item.failed_event_id AND item.state = 'produced' AND f.status IN ('open', 'resolved')`,
		append(args, partitions, offsets, a.PipelineId)...)
	return classify(err)
}

// SetVerifying moves on once everything has been sent.
func (s *Store) SetVerifying(ctx context.Context, id uuid.UUID) error {
	_, err := s.pool.Exec(ctx, `UPDATE replays SET state = 'verifying' WHERE id = $1 AND state = 'producing'
		AND NOT EXISTS (SELECT FROM replay_items WHERE replay_id = $1 AND state = 'queued')`, id)
	return classify(err)
}

// Landed says that an event was seen in a Kafka sink.
type Landed struct {
	Ref
	Sink string
}

// MarkLanded records evidence from sink topics together with how far they were read.
func (s *Store) MarkLanded(ctx context.Context, a ActiveReplay, found []Landed, offsets map[string]map[int32]int64) error {
	b, err := json.Marshal(offsets)
	if err != nil {
		return err
	}
	return classify(pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if len(found) > 0 {
			sinks := make([]string, len(found))
			for i, l := range found {
				sinks[i] = l.Sink
			}
			args := append([]any{a.Id}, refs(found, func(l Landed) Ref { return l.Ref })...)
			if _, err := tx.Exec(ctx, `WITH found AS (
					SELECT topic, partition, at, node, array_agg(DISTINCT sink) sinks
					FROM unnest($2::text[], $3::integer[], $4::bigint[], $5::text[], $6::text[]) AS l (topic, partition, at, node, sink) GROUP BY topic, partition, at, node)
				UPDATE replay_items i SET landed = ARRAY(SELECT DISTINCT unnest(i.landed || found.sinks))
				FROM found JOIN failed_events f ON f.pipeline_id = $7 AND f.source_topic = found.topic AND f.source_partition = found.partition
					AND f.source_offset = found.at AND f.node_id = found.node
				WHERE i.replay_id = $1 AND i.failed_event_id = f.id`, append(args, sinks, a.PipelineId)...); err != nil {
				return err
			}
		}
		_, err := tx.Exec(ctx, `UPDATE replays SET sink_offsets = $2 WHERE id = $1`, a.Id, b)
		return err
	}))
}

// Processed returns sent events that the pipeline has finished with, going by
// the offsets it has committed for the replay topic.
func (s *Store) Processed(ctx context.Context, id uuid.UUID, committed map[int32]int64, limit int) ([]Item, error) {
	partitions, offsets := columns(committed)
	rows, err := s.pool.Query(ctx, `SELECT i.failed_event_id, f.node_id, f.source_topic, f.source_partition, f.source_offset, i.sinks, i.landed
		FROM replay_items i JOIN failed_events f ON f.id = i.failed_event_id JOIN unnest($2::integer[], $3::bigint[]) AS c (partition, committed) ON c.partition = i.replay_partition
		WHERE i.replay_id = $1 AND i.state = 'produced' AND i.replay_offset < c.committed ORDER BY i.position LIMIT $4`, id, partitions, offsets, limit)
	if err != nil {
		return nil, classify(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Item, error) {
		var i Item
		return i, r.Scan(&i.Failure, &i.Node, &i.Topic, &i.Partition, &i.Offset, &i.Sinks, &i.Landed)
	})
	return out, classify(err)
}

// Outcome is what became of an item.
type Outcome struct {
	Failure uuid.UUID
	State   api.ReplayItemState
	Error   string
}

// Settle records outcomes. An item whose failure arrived first keeps it.
func (s *Store) Settle(ctx context.Context, id uuid.UUID, all []Outcome) error {
	b := &pgx.Batch{}
	for _, o := range all {
		then := notReplayed
		switch o.State {
		case api.ReplayItemStateApplied, api.ReplayItemStateSuperseded, api.ReplayItemStateFiltered:
			then = `UPDATE failed_events f SET status = 'resolved', resolved_at = now() FROM item WHERE f.id = item.failed_event_id`
		}
		b.Queue(`WITH item AS (UPDATE replay_items SET state = $3, error = NULLIF($4, ''), updated_at = now()
			WHERE replay_id = $1 AND failed_event_id = $2 AND state IN ('queued', 'produced') RETURNING replay_id, failed_event_id) `+then,
			id, o.Failure, o.State, o.Error)
	}
	return classify(pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error { return tx.SendBatch(ctx, b).Close() }))
}

// GiveUp marks everything that was sent and has no outcome as unconfirmed.
func (s *Store) GiveUp(ctx context.Context, id uuid.UUID, why string) error {
	_, err := s.pool.Exec(ctx, `WITH item AS (UPDATE replay_items SET state = 'unconfirmed', error = $2, updated_at = now()
			WHERE replay_id = $1 AND state = 'produced' RETURNING replay_id, failed_event_id) `+notReplayed, id, why)
	return classify(err)
}

// FinishReplay ends a replay when every item has an outcome.
func (s *Store) FinishReplay(ctx context.Context, id uuid.UUID) (bool, error) {
	tag, err := s.pool.Exec(ctx, `UPDATE replays SET state = CASE WHEN cancelled_at IS NULL THEN 'completed' ELSE 'cancelled' END, ended_at = now(), waiting_for = NULL
		WHERE id = $1 AND state = 'verifying' AND NOT EXISTS (SELECT FROM replay_items WHERE replay_id = $1 AND state IN ('queued', 'produced'))`, id)
	return tag.RowsAffected() > 0, classify(err)
}
