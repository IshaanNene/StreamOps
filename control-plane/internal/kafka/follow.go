package kafka

import (
	"context"
	"errors"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
)

// Offsets holds one offset for each partition of a topic.
type Offsets map[int32]int64

// Committed returns the offsets a group has committed for a topic. It is empty
// if the group has none.
func (c *Client) Committed(ctx context.Context, group, topic string) (Offsets, error) {
	all, err := c.admin.FetchOffsets(ctx, group)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return nil, classify(err)
	}
	out := Offsets{}
	for p, o := range all[topic] {
		if o.Err != nil {
			return nil, classify(o.Err)
		}
		out[p] = o.At
	}
	return out, nil
}

// Commit stores how far a group without members has read.
func (c *Client) Commit(ctx context.Context, group, topic string, at Offsets) error {
	offsets := kadm.Offsets{}
	for p, o := range at {
		offsets.AddOffset(topic, p, o, -1)
	}
	return classify(c.admin.CommitAllOffsets(ctx, group, offsets))
}

// Ends returns the end offsets of topics. A topic that does not exist is left out.
func (c *Client) Ends(ctx context.Context, topics ...string) (map[string]Offsets, error) {
	out := map[string]Offsets{}
	if len(topics) == 0 {
		return out, nil // Kafka would take this as a question about every topic
	}
	listed, err := c.admin.ListEndOffsets(ctx, topics...)
	if err != nil {
		return nil, classify(err)
	}
	for topic, partitions := range listed {
		at := Offsets{}
		for p, o := range partitions {
			if errors.Is(o.Err, kerr.UnknownTopicOrPartition) {
				continue
			}
			if o.Err != nil {
				return nil, classify(o.Err)
			}
			at[p] = o.Offset
		}
		if len(at) > 0 {
			out[topic] = at
		}
	}
	return out, nil
}

// Unread returns what a group has yet to read of each topic. Topics that it has
// read to the end, or that do not exist, are left out.
func (c *Client) Unread(ctx context.Context, group string, topics ...string) (map[string]map[int32]Span, error) {
	ends, err := c.Ends(ctx, topics...)
	if err != nil || len(ends) == 0 {
		return nil, err
	}
	committed, err := c.admin.FetchOffsets(ctx, group)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return nil, classify(err)
	}
	out := map[string]map[int32]Span{}
	for topic, at := range ends {
		for p, end := range at {
			lo := int64(0)
			if o, ok := committed.Lookup(topic, p); ok && o.Err == nil && o.At <= end {
				lo = o.At // beyond the end means that the topic was deleted and made again
			}
			if lo < end {
				if out[topic] == nil {
					out[topic] = map[int32]Span{}
				}
				out[topic][p] = Span{lo, end}
			}
		}
	}
	for topic, spans := range out {
		starts, err := c.admin.ListStartOffsets(ctx, topic)
		if err != nil {
			return nil, classify(err)
		}
		for p, s := range spans {
			start, ok := starts.Lookup(topic, p)
			if !ok || start.Err != nil {
				return nil, classify(errors.New("partition offsets are missing"))
			}
			if s.Lo = max(s.Lo, start.Offset); s.Lo < s.Hi {
				spans[p] = s
			} else {
				delete(spans, p)
			}
		}
		if len(spans) == 0 {
			delete(out, topic)
		}
	}
	return out, nil
}

// At returns one record, or nil if Kafka no longer has it.
func (c *Client) At(ctx context.Context, topic string, partition int32, offset int64) (*kgo.Record, error) {
	if _, err := c.describe(ctx, topic); err != nil {
		if apperr.From(err).Code == apperr.CodeNotFound {
			return nil, nil
		}
		return nil, err
	}
	starts, ends, err := c.bounds(ctx, topic)
	if err != nil {
		return nil, err
	}
	start, ok1 := starts.Lookup(topic, partition)
	end, ok2 := ends.Lookup(topic, partition)
	if !ok1 || !ok2 || offset < start.Offset || offset >= end.Offset {
		return nil, nil
	}
	var found *kgo.Record
	err = c.Read(ctx, topic, map[int32]Span{partition: {offset, offset + 1}}, func(r *kgo.Record) error {
		if r.Offset == offset { // compaction may have removed it
			found = r
		}
		return nil
	})
	return found, err
}

// Produce sends records in order and waits for all of them. Each result says
// where its record is. A record that failed may still have been written.
func (c *Client) Produce(ctx context.Context, records []*kgo.Record) []error {
	out := make([]error, len(records))
	at := map[*kgo.Record]int{}
	for i, r := range records {
		at[r] = i
	}
	for _, r := range c.kgo.ProduceSync(ctx, records...) {
		if errors.Is(r.Err, kerr.MessageTooLarge) {
			out[at[r.Record]] = apperr.Invalid("value", "Kafka refuses it as too large for the replay topic.")
		} else {
			out[at[r.Record]] = classify(r.Err)
		}
	}
	return out
}
