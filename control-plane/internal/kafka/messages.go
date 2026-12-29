package kafka

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"errors"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
)

const (
	searchBudget = 50_000 // messages examined by one text search
	searchChunk  = 10_000 // messages read between checks for enough matches
	stallAfter   = 2 * time.Second
	headerBytes  = 1024
)

type MessageQuery struct {
	Topic         string
	Partition     *int32
	Offset        *int64
	Timestamp     *time.Time
	Contains      string
	Limit         int
	MaxValueBytes int
}

// Span is the half-open offset range [Lo, Hi) of one partition.
type Span struct{ Lo, Hi int64 }

// Messages reads newest first by default, or forwards from an offset or time.
func (c *Client) Messages(ctx context.Context, q MessageQuery) (api.MessageList, error) {
	if _, err := c.describe(ctx, q.Topic); err != nil {
		return api.MessageList{}, err
	}
	starts, ends, err := c.bounds(ctx, q.Topic)
	if err != nil {
		return api.MessageList{}, err
	}
	left := map[int32]Span{}
	for p, end := range ends[q.Topic] {
		start, ok := starts.Lookup(q.Topic, p)
		if q.Partition != nil && *q.Partition != p {
			continue
		}
		if end.Err != nil || !ok || start.Err != nil {
			return api.MessageList{}, classify(cmp.Or(end.Err, start.Err, errors.New("partition offsets are missing")))
		}
		left[p] = Span{start.Offset, end.Offset}
	}
	if q.Partition != nil && len(left) == 0 {
		return api.MessageList{}, apperr.NotFound("Partition")
	}

	forwards := q.Offset != nil || q.Timestamp != nil
	if q.Offset != nil {
		s := left[*q.Partition]
		left[*q.Partition] = Span{min(max(s.Lo, *q.Offset), s.Hi), s.Hi}
	}
	if q.Timestamp != nil {
		after, err := c.admin.ListOffsetsAfterMilli(ctx, q.Timestamp.UnixMilli(), q.Topic)
		if err != nil {
			return api.MessageList{}, classify(err)
		}
		for p, s := range left {
			o, ok := after.Lookup(q.Topic, p)
			if !ok || o.Err != nil {
				return api.MessageList{}, classify(cmp.Or(o.Err, errors.New("partition offsets are missing")))
			}
			left[p] = Span{min(max(s.Lo, o.Offset), s.Hi), s.Hi}
		}
	}

	needle := []byte(q.Contains)
	perPartition := int64(q.Limit)
	if len(needle) > 0 && len(left) > 0 {
		perPartition = max(perPartition, int64(searchChunk/len(left)))
	}
	var found []*kgo.Record
	scanned := 0
	for {
		chunk := map[int32]Span{}
		for p, s := range left {
			if s.Lo >= s.Hi {
				continue
			}
			if forwards {
				mid := min(s.Lo+perPartition, s.Hi)
				chunk[p], left[p] = Span{s.Lo, mid}, Span{mid, s.Hi}
			} else {
				mid := max(s.Hi-perPartition, s.Lo)
				chunk[p], left[p] = Span{mid, s.Hi}, Span{s.Lo, mid}
			}
		}
		if len(chunk) == 0 {
			break
		}
		if err := c.Read(ctx, q.Topic, chunk, func(r *kgo.Record) error {
			scanned++
			if len(needle) == 0 || contains(r, needle) {
				found = append(found, r)
			}
			return nil
		}); err != nil {
			return api.MessageList{}, err
		}
		if len(needle) == 0 || len(found) >= q.Limit || scanned >= searchBudget {
			break
		}
	}

	slices.SortFunc(found, func(a, b *kgo.Record) int {
		order := cmp.Or(a.Timestamp.Compare(b.Timestamp), cmp.Compare(a.Partition, b.Partition), cmp.Compare(a.Offset, b.Offset))
		if forwards {
			return order
		}
		return -order
	})
	out := api.MessageList{Items: []api.Message{}, Scanned: scanned, Exhausted: len(found) <= q.Limit}
	for _, s := range left {
		out.Exhausted = out.Exhausted && s.Lo >= s.Hi
	}
	for _, r := range found[:min(len(found), q.Limit)] {
		out.Items = append(out.Items, message(r, q.MaxValueBytes))
	}
	return out, nil
}

// Newest returns up to n of a topic's latest records, oldest first.
func (c *Client) Newest(ctx context.Context, topic string, n int) ([]*kgo.Record, error) {
	if _, err := c.describe(ctx, topic); err != nil {
		return nil, err
	}
	starts, ends, err := c.bounds(ctx, topic)
	if err != nil {
		return nil, err
	}
	spans := map[int32]Span{}
	for p, end := range ends[topic] {
		start, ok := starts.Lookup(topic, p)
		if end.Err != nil || !ok || start.Err != nil {
			return nil, classify(cmp.Or(end.Err, start.Err, errors.New("partition offsets are missing")))
		}
		if lo := max(start.Offset, end.Offset-int64(n)); lo < end.Offset {
			spans[p] = Span{lo, end.Offset}
		}
	}
	var found []*kgo.Record
	if len(spans) > 0 {
		if err := c.Read(ctx, topic, spans, func(r *kgo.Record) error { found = append(found, r); return nil }); err != nil {
			return nil, err
		}
	}
	slices.SortFunc(found, func(a, b *kgo.Record) int {
		return cmp.Or(a.Timestamp.Compare(b.Timestamp), cmp.Compare(a.Partition, b.Partition), cmp.Compare(a.Offset, b.Offset))
	})
	return found[max(0, len(found)-n):], nil
}

// Read calls fn for every record in the spans, using a short-lived client. It
// stops at the first error that fn returns.
func (c *Client) Read(ctx context.Context, topic string, spans map[int32]Span, fn func(*kgo.Record) error) error {
	from := map[int32]kgo.Offset{}
	pending := map[int32]int64{}
	for p, s := range spans {
		if s.Lo >= s.Hi {
			continue
		}
		from[p] = kgo.NewOffset().At(s.Lo)
		pending[p] = s.Hi
	}
	if len(from) == 0 {
		return nil
	}
	cl, err := kgo.NewClient(append(c.options(),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: from}),
		// Transaction markers use offsets too. Without them a span that ends in
		// one would look unfinished.
		kgo.KeepControlRecords(),
		kgo.FetchMaxWait(250*time.Millisecond),
	)...)
	if err != nil {
		return err
	}
	defer cl.Close()

	for len(pending) > 0 {
		// Compaction can remove the last records of a span, so no news for a
		// while means the end, not a failure.
		pollCtx, cancel := context.WithTimeout(ctx, stallAfter)
		fetches := cl.PollFetches(pollCtx)
		stalled := pollCtx.Err() != nil
		cancel()
		if err := ctx.Err(); err != nil {
			return classify(err)
		}
		for _, e := range fetches.Errors() {
			if !errors.Is(e.Err, context.DeadlineExceeded) {
				return classify(e.Err)
			}
		}
		var failed error
		fetches.EachRecord(func(r *kgo.Record) {
			hi, ok := pending[r.Partition]
			if !ok || failed != nil {
				return
			}
			if r.Offset < hi && !r.Attrs.IsControl() {
				failed = fn(r)
			}
			if r.Offset >= hi-1 {
				delete(pending, r.Partition)
			}
		})
		if failed != nil {
			return failed
		}
		if stalled && fetches.NumRecords() == 0 {
			// Silence also looks like this when the broker has just gone away.
			if err := cl.Ping(ctx); err != nil {
				return classify(err)
			}
			return nil
		}
	}
	return nil
}

func contains(r *kgo.Record, needle []byte) bool {
	if bytes.Contains(r.Value, needle) || bytes.Contains(r.Key, needle) {
		return true
	}
	return slices.ContainsFunc(r.Headers, func(h kgo.RecordHeader) bool {
		return bytes.Contains([]byte(h.Key), needle) || bytes.Contains(h.Value, needle)
	})
}

func message(r *kgo.Record, maxValue int) api.Message {
	m := api.Message{Partition: r.Partition, Offset: r.Offset, Timestamp: r.Timestamp.UTC(),
		Key: Encode(r.Key, headerBytes), Value: Encode(r.Value, maxValue), Headers: []api.Header{}}
	for _, h := range r.Headers {
		v := Encode(h.Value, headerBytes)
		if v == nil {
			v = &api.Bytes{Encoding: api.Utf8}
		}
		m.Headers = append(m.Headers, api.Header{Key: h.Key, Value: *v})
	}
	return m
}

// Encode makes bytes readable in JSON. It returns nil for nil, which Kafka
// distinguishes from empty.
func Encode(b []byte, limit int) *api.Bytes {
	if b == nil {
		return nil
	}
	out := &api.Bytes{Size: len(b), Encoding: api.Utf8}
	text := utf8.Valid(b)
	if len(b) > limit {
		out.Truncated = true
		b = b[:limit]
		// Do not cut a character in half.
		for text && !utf8.Valid(b) {
			b = b[:len(b)-1]
		}
	}
	if text {
		out.Data = string(b)
	} else {
		out.Encoding, out.Data = api.Base64, base64.StdEncoding.EncodeToString(b)
	}
	return out
}
