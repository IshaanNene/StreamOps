//go:build integration

// Package integration tests against real Kafka and PostgreSQL. Run it with
// `make test-integration`, which starts deploy/test/compose.yaml.
package integration

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/kafka"
)

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

var brokers = env("TEST_KAFKA_BROKERS", "127.0.0.1:39092")

func must[T any](t *testing.T) func(T, error) T {
	return func(v T, err error) T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
}

func wantCode(t *testing.T, err error, code string) {
	t.Helper()
	if err == nil || apperr.From(err).Code != code {
		t.Errorf("got error %v, want code %s", err, code)
	}
}

func p[T any](v T) *T { return &v }

func setup(t *testing.T, partitions int32) (context.Context, *kafka.Client, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	c := must[*kafka.Client](t)(kafka.New([]string{brokers}))
	t.Cleanup(c.Close)
	topic := fmt.Sprintf("t-%d", time.Now().UnixNano())
	if !must[bool](t)(c.CreateTopic(ctx, topic, partitions, nil)) {
		t.Fatal("topic already existed")
	}
	return ctx, c, topic
}

func produce(t *testing.T, ctx context.Context, recs ...*kgo.Record) {
	t.Helper()
	cl := must[*kgo.Client](t)(kgo.NewClient(kgo.SeedBrokers(brokers), kgo.RecordPartitioner(kgo.ManualPartitioner())))
	defer cl.Close()
	if err := cl.ProduceSync(ctx, recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

func offsets(l api.MessageList) string {
	var b strings.Builder
	for _, m := range l.Items {
		fmt.Fprintf(&b, "%d/%d ", m.Partition, m.Offset)
	}
	return strings.TrimSpace(b.String())
}

func TestReadPositions(t *testing.T) {
	t.Parallel()
	ctx, c, topic := setup(t, 2)
	base := time.Now().Add(-time.Hour).Truncate(time.Second)
	var recs []*kgo.Record
	for i := range 10 { // even seconds to partition 0, odd to partition 1
		recs = append(recs, &kgo.Record{Topic: topic, Partition: int32(i % 2), Value: fmt.Appendf(nil, "v%d", i),
			Timestamp: base.Add(time.Duration(i) * time.Second)})
	}
	produce(t, ctx, recs...)

	for _, x := range []struct {
		name      string
		q         kafka.MessageQuery
		want      string
		exhausted bool
	}{
		{"newest across partitions", kafka.MessageQuery{Limit: 3}, "1/4 0/4 1/3", false},
		{"newest in one partition", kafka.MessageQuery{Limit: 2, Partition: p(int32(0))}, "0/4 0/3", false},
		{"everything", kafka.MessageQuery{Limit: 50, Partition: p(int32(0))}, "0/4 0/3 0/2 0/1 0/0", true},
		{"from an offset", kafka.MessageQuery{Limit: 2, Partition: p(int32(1)), Offset: p(int64(2))}, "1/2 1/3", false},
		{"last page", kafka.MessageQuery{Limit: 5, Partition: p(int32(1)), Offset: p(int64(3))}, "1/3 1/4", true},
		{"past the end", kafka.MessageQuery{Limit: 5, Partition: p(int32(1)), Offset: p(int64(99))}, "", true},
		{"from a time", kafka.MessageQuery{Limit: 3, Timestamp: p(base.Add(5 * time.Second))}, "1/2 0/3 1/3", false},
		{"after the last message", kafka.MessageQuery{Limit: 3, Timestamp: p(base.Add(time.Minute))}, "", true},
		{"search", kafka.MessageQuery{Limit: 5, Contains: "v7"}, "1/3", true},
		{"search with no match", kafka.MessageQuery{Limit: 5, Contains: "nope"}, "", true},
	} {
		x.q.Topic, x.q.MaxValueBytes = topic, 100
		got, err := c.Messages(ctx, x.q)
		if err != nil {
			t.Errorf("%s: %v", x.name, err)
		} else if offsets(got) != x.want || got.Exhausted != x.exhausted {
			t.Errorf("%s: got %q exhausted=%v, want %q exhausted=%v", x.name, offsets(got), got.Exhausted, x.want, x.exhausted)
		}
	}

	_, err := c.Messages(ctx, kafka.MessageQuery{Topic: topic, Partition: p(int32(9)), Limit: 1})
	wantCode(t, err, apperr.CodeNotFound)
	_, err = c.Messages(ctx, kafka.MessageQuery{Topic: "missing", Limit: 1})
	wantCode(t, err, apperr.CodeNotFound)
}

func TestSearchFindsARareMessageInALargeTopic(t *testing.T) {
	t.Parallel()
	ctx, c, topic := setup(t, 4)
	var recs []*kgo.Record
	for i := range 30_000 {
		r := &kgo.Record{Topic: topic, Partition: int32(i % 4), Value: []byte("ordinary")}
		if i == 1000 { // oldest part of the topic, so several chunks are needed
			r.Headers = []kgo.RecordHeader{{Key: "defect", Value: []byte("wrong_type")}}
		}
		recs = append(recs, r)
	}
	produce(t, ctx, recs...)
	got := must[api.MessageList](t)(c.Messages(ctx, kafka.MessageQuery{Topic: topic, Contains: "wrong_type", Limit: 10}))
	if offsets(got) != "0/250" || !got.Exhausted || got.Scanned != 30_000 {
		t.Errorf("got %q exhausted=%v scanned=%d", offsets(got), got.Exhausted, got.Scanned)
	}
}

func TestPayloadEncoding(t *testing.T) {
	t.Parallel()
	ctx, c, topic := setup(t, 1)
	produce(t, ctx,
		&kgo.Record{Topic: topic, Key: []byte("k"), Value: nil},
		&kgo.Record{Topic: topic, Value: []byte{}},
		&kgo.Record{Topic: topic, Value: []byte{0xff, 0x00}},
		&kgo.Record{Topic: topic, Value: []byte("aé")}, // é is two bytes, cut after the first
	)
	got := must[api.MessageList](t)(c.Messages(ctx, kafka.MessageQuery{Topic: topic, Partition: p(int32(0)), Offset: p(int64(0)), Limit: 9, MaxValueBytes: 2}))
	if len(got.Items) != 4 {
		t.Fatalf("got %d messages", len(got.Items))
	}
	if m := got.Items[0]; m.Value != nil || m.Key.Data != "k" {
		t.Errorf("tombstone: %+v", m)
	}
	if m := got.Items[1]; m.Value == nil || m.Value.Size != 0 || m.Key != nil {
		t.Errorf("empty value and missing key: %+v", m)
	}
	if v := got.Items[2].Value; v.Encoding != api.Base64 || v.Data != "/wA=" {
		t.Errorf("binary: %+v", v)
	}
	if v := got.Items[3].Value; v.Data != "a" || !v.Truncated || v.Size != 3 || v.Encoding != api.Utf8 {
		t.Errorf("truncated text: %+v", v)
	}
}

// A transaction ends with a marker that uses an offset but is not a message.
func TestTopicEndingInTransactionMarker(t *testing.T) {
	t.Parallel()
	ctx, c, topic := setup(t, 1)
	cl := must[*kgo.Client](t)(kgo.NewClient(kgo.SeedBrokers(brokers), kgo.TransactionalID(topic)))
	defer cl.Close()
	if err := cl.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: topic, Value: []byte("x")}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	if err := cl.EndTransaction(ctx, kgo.TryCommit); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	got := must[api.MessageList](t)(c.Messages(ctx, kafka.MessageQuery{Topic: topic, Limit: 10, MaxValueBytes: 10}))
	if offsets(got) != "0/0" || got.Scanned != 1 {
		t.Errorf("got %q scanned=%d", offsets(got), got.Scanned)
	}
	if d := time.Since(start); d > 1500*time.Millisecond {
		t.Errorf("took %s: the reader waited for a record that will never come", d)
	}
}

func TestTopicsAndGroups(t *testing.T) {
	t.Parallel()
	ctx, c, topic := setup(t, 2)
	if must[bool](t)(c.CreateTopic(ctx, topic, 2, nil)) {
		t.Error("creating the topic twice reported a new topic")
	}
	for i := range int32(2) {
		produce(t, ctx, &kgo.Record{Topic: topic, Partition: i, Value: []byte("a")}, &kgo.Record{Topic: topic, Partition: i, Value: []byte("b")})
	}
	retained := topic + "-r"
	must[bool](t)(c.CreateTopic(ctx, retained, 1, p(int64(60_000))))
	d := must[api.TopicDetail](t)(c.Topic(ctx, retained))
	if len(d.Config) != 1 || d.Config[0] != (api.TopicConfig{Key: "retention.ms", Value: "60000"}) {
		t.Errorf("config = %v", d.Config)
	}
	d = must[api.TopicDetail](t)(c.Topic(ctx, topic))
	if d.Topic.Messages != 4 || len(d.Partitions) != 2 || d.Partitions[1].EndOffset != 2 || d.Partitions[1].Leader != 1 {
		t.Errorf("topic = %+v", d)
	}

	// Consume everything, commit only one record of partition 0.
	group := topic + "-g"
	cl := must[*kgo.Client](t)(kgo.NewClient(kgo.SeedBrokers(brokers), kgo.ConsumerGroup(group), kgo.ConsumeTopics(topic),
		kgo.ClientID("reader"), kgo.DisableAutoCommit(), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart())))
	defer cl.Close()
	var seen []*kgo.Record
	for len(seen) < 4 {
		f := cl.PollFetches(ctx)
		if err := f.Err(); err != nil {
			t.Fatal(err)
		}
		seen = append(seen, f.Records()...)
	}
	for _, r := range seen {
		if r.Partition == 0 && r.Offset == 0 {
			if err := cl.CommitRecords(ctx, r); err != nil {
				t.Fatal(err)
			}
		}
	}
	g := must[api.GroupDetail](t)(c.Group(ctx, group))
	if g.Group.Lag == nil || *g.Group.Lag != 3 || g.Group.Members != 1 || g.Group.State != "Stable" {
		t.Errorf("group = %+v", g.Group)
	}
	if len(g.Partitions) != 2 {
		t.Fatalf("partitions = %+v", g.Partitions)
	}
	if x := g.Partitions[0]; *x.CommittedOffset != 1 || *x.Lag != 1 || *x.ClientId != "reader" {
		t.Errorf("committed partition = %+v", x)
	}
	if x := g.Partitions[1]; x.CommittedOffset != nil || *x.Lag != 2 {
		t.Errorf("uncommitted partition = %+v", x)
	}
	_, err := c.Group(ctx, "missing")
	wantCode(t, err, apperr.CodeNotFound)
}

func TestUnreachableKafkaFailsFast(t *testing.T) {
	t.Parallel()
	c := must[*kafka.Client](t)(kafka.New([]string{"127.0.0.1:1"}))
	defer c.Close()
	start := time.Now()
	_, err := c.Topics(context.Background())
	wantCode(t, err, apperr.CodeUnavailable)
	if d := time.Since(start); d > 6*time.Second {
		t.Errorf("took %s", d)
	}
}
