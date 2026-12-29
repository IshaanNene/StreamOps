package kafka

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
)

// fake starts an in-process Kafka, so these tests run on any machine.
func fake(t *testing.T, opts ...kfake.Opt) (*Client, *kfake.Cluster) {
	t.Helper()
	cluster, err := kfake.NewCluster(append([]kfake.Opt{kfake.NumBrokers(1)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	c, err := New(cluster.ListenAddrs())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c, cluster
}

// hide makes the cluster deny knowing a topic for the next n metadata requests.
func hide(cluster *kfake.Cluster, topic string, n int) {
	cluster.ControlKey(int16(kmsg.Metadata), func(req kmsg.Request) (kmsg.Response, error, bool) {
		if n == 0 {
			cluster.DropControl()
			return nil, nil, false
		}
		cluster.KeepControl()
		asked := req.(*kmsg.MetadataRequest)
		if len(asked.Topics) != 1 || asked.Topics[0].Topic == nil || *asked.Topics[0].Topic != topic {
			return nil, nil, false
		}
		n--
		resp := asked.ResponseKind().(*kmsg.MetadataResponse)
		missing := kmsg.NewMetadataResponseTopic()
		missing.Topic, missing.ErrorCode = &topic, kerr.UnknownTopicOrPartition.Code
		resp.Topics = append(resp.Topics, missing)
		return resp, nil, true
	})
}

// Kafka confirms a new topic before every broker has heard of it.
func TestNewTopicCanBeOpenedAtOnce(t *testing.T) {
	c, cluster := fake(t)
	hide(cluster, "orders", 3)
	created, err := c.CreateTopic(t.Context(), "orders", 2, nil)
	if err != nil || !created {
		t.Fatalf("created=%v err=%v", created, err)
	}
	d, err := c.Topic(t.Context(), "orders")
	if err != nil || len(d.Partitions) != 2 {
		t.Errorf("topic = %+v, err = %v", d, err)
	}
}

func TestCreatingATopicDoesNotWaitForever(t *testing.T) {
	c, cluster := fake(t)
	hide(cluster, "orders", 10_000)
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	if created, err := c.CreateTopic(ctx, "orders", 1, nil); err != nil || !created {
		t.Errorf("created=%v err=%v, want success: the topic exists", created, err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("took %s", d)
	}
}

func produce(t *testing.T, cluster *kfake.Cluster, recs ...*kgo.Record) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cluster.ListenAddrs()...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if err := cl.ProduceSync(t.Context(), recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}
}

// Following next offsets must show every message once, wherever pages are cut.
func TestPagingSeesEveryMessageOnce(t *testing.T) {
	c, cluster := fake(t, kfake.SeedTopics(1, "orders"))
	const total = 97
	var recs []*kgo.Record
	for i := range total {
		recs = append(recs, &kgo.Record{Topic: "orders", Value: []byte(strconv.Itoa(i))})
	}
	produce(t, cluster, recs...)
	partition := int32(0)
	for _, limit := range []int{1, 10, 96, 97, 98} {
		next, seen := int64(0), 0
		for {
			offset := next
			page, err := c.Messages(t.Context(), MessageQuery{Topic: "orders", Partition: &partition, Offset: &offset, Limit: limit, MaxValueBytes: 10})
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range page.Items {
				if m.Value.Data != strconv.Itoa(seen) {
					t.Fatalf("limit %d: message %d holds %q", limit, seen, m.Value.Data)
				}
				seen++
				next = m.Offset + 1
			}
			if page.Exhausted {
				break
			}
			if len(page.Items) == 0 {
				t.Fatalf("limit %d: an empty page says there are more", limit)
			}
		}
		if seen != total {
			t.Errorf("limit %d: saw %d of %d", limit, seen, total)
		}
	}
}

// Retention removes the oldest messages, so a partition rarely starts at zero.
func TestDeletedMessagesAreSkipped(t *testing.T) {
	c, cluster := fake(t, kfake.SeedTopics(1, "orders"))
	var recs []*kgo.Record
	for i := range 10 {
		recs = append(recs, &kgo.Record{Topic: "orders", Value: []byte(strconv.Itoa(i))})
	}
	produce(t, cluster, recs...)
	if err := cluster.DeleteRecords("orders", 0, 7); err != nil {
		t.Fatal(err)
	}
	partition, offset := int32(0), int64(2)
	for _, q := range []MessageQuery{{}, {Partition: &partition, Offset: &offset}} {
		q.Topic, q.Limit, q.MaxValueBytes = "orders", 50, 10
		got, err := c.Messages(t.Context(), q)
		if err != nil || len(got.Items) != 3 || !got.Exhausted {
			t.Errorf("offset %v: %d messages, exhausted=%v, err=%v", q.Offset, len(got.Items), got.Exhausted, err)
		}
	}
	d, err := c.Topic(t.Context(), "orders")
	if err != nil || d.Topic.Messages != 3 || d.Partitions[0].StartOffset != 7 {
		t.Errorf("topic = %+v, err = %v", d, err)
	}
}

// A search with no match in a huge topic has to stop, and say that it did.
func TestSearchStopsAtItsBudget(t *testing.T) {
	c, cluster := fake(t, kfake.SeedTopics(2, "orders"))
	recs := make([]*kgo.Record, searchBudget+20_000)
	for i := range recs {
		recs[i] = &kgo.Record{Topic: "orders", Partition: int32(i % 2), Value: []byte("x")}
	}
	produce(t, cluster, recs...)
	got, err := c.Messages(t.Context(), MessageQuery{Topic: "orders", Contains: "absent", Limit: 10})
	if err != nil || len(got.Items) != 0 || got.Exhausted || got.Scanned != searchBudget {
		t.Errorf("found %d, scanned %d, exhausted=%v, err=%v", len(got.Items), got.Scanned, got.Exhausted, err)
	}
}

func TestSampleAndLag(t *testing.T) {
	c, cluster := fake(t, kfake.SeedTopics(1, "orders"))
	produce(t, cluster, &kgo.Record{Topic: "orders"}, &kgo.Record{Topic: "orders"}, &kgo.Record{Topic: "orders"})
	var offsets kadm.Offsets
	offsets.AddOffset("orders", 0, 1, -1)
	if err := c.admin.CommitAllOffsets(t.Context(), "billing", offsets); err != nil {
		t.Fatal(err)
	}
	s, err := c.Sample(t.Context())
	if err != nil || s.Groups != 1 || s.TotalLag != 2 || s.Ends["orders"] != 3 {
		t.Errorf("sample = %+v, err = %v", s, err)
	}
	groups, err := c.Groups(t.Context())
	if err != nil || len(groups) != 1 || groups[0].Name != "billing" || groups[0].Members != 0 || *groups[0].Lag != 2 {
		t.Errorf("groups = %+v, err = %v", groups, err)
	}
}

func TestLoginWithoutDocker(t *testing.T) {
	for _, mechanism := range []string{"PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"} {
		cluster, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.EnableSASL(), kfake.Superuser(mechanism, "test", "right"))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(cluster.Close)
		for _, password := range []string{"right", "wrong"} {
			security, err := Security(false, mechanism, "test", password)
			if err != nil {
				t.Fatal(err)
			}
			c, err := New(cluster.ListenAddrs(), security...)
			if err != nil {
				t.Fatal(err)
			}
			_, err = c.Topics(t.Context())
			c.Close()
			if (err == nil) != (password == "right") {
				t.Errorf("%s with the %s password: err = %v", mechanism, password, err)
			}
		}
	}
}

func TestClassify(t *testing.T) {
	known := apperr.NotFound("Topic")
	for _, x := range []struct {
		name string
		err  error
		code string
	}{
		{"already explained", known, apperr.CodeNotFound},
		{"network", errors.New("connection refused"), apperr.CodeUnavailable},
		{"broker asks to retry", kerr.LeaderNotAvailable, apperr.CodeUnavailable},
		{"rejected login", fmt.Errorf("dial: %w", kerr.SaslAuthenticationFailed), apperr.CodeUnavailable},
		{"broker says no", kerr.TopicAuthorizationFailed, apperr.CodeInternal},
	} {
		if got := apperr.From(classify(x.err)).Code; got != x.code {
			t.Errorf("%s: got %s, want %s", x.name, got, x.code)
		}
	}
	if classify(nil) != nil {
		t.Error("no error became an error")
	}
}

// Whatever bytes a message holds, the console must get valid text or the exact
// bytes, and never more than it asked for.
func FuzzEncode(f *testing.F) {
	for _, s := range []string{"", "a", "aé", "日本語", "\xff\x00", "\xe6\x97", "😀😀", "\xed\xa0\x80"} {
		f.Add([]byte(s), 3)
	}
	f.Fuzz(func(t *testing.T, in []byte, limit int) {
		if limit < 0 || in == nil {
			t.Skip()
		}
		out := Encode(in, limit)
		if out.Size != len(in) || out.Truncated != (len(in) > limit) {
			t.Fatalf("size=%d truncated=%v for %d bytes, limit %d", out.Size, out.Truncated, len(in), limit)
		}
		data := []byte(out.Data)
		if out.Encoding == api.Base64 {
			var err error
			if data, err = base64.StdEncoding.DecodeString(out.Data); err != nil {
				t.Fatal(err)
			}
		}
		if (out.Encoding == api.Utf8) != utf8.Valid(in) || (out.Encoding == api.Utf8 && !utf8.ValidString(out.Data)) {
			t.Fatalf("%q was sent as %s", in, out.Encoding)
		}
		if len(data) > limit && limit < len(in) || !bytes.HasPrefix(in, data) {
			t.Fatalf("%q is not the start of %q within %d bytes", data, in, limit)
		}
		if out.Encoding == api.Utf8 && out.Truncated && limit-len(data) >= utf8.UTFMax {
			t.Fatalf("dropped more than a cut character: %q of %q, limit %d", data, in, limit)
		}
	})
}

func TestNewestRecordsAcrossPartitions(t *testing.T) {
	c, cluster := fake(t, kfake.SeedTopics(3, "orders"))
	if got, err := c.Newest(t.Context(), "orders", 5); err != nil || len(got) != 0 {
		t.Fatalf("empty topic: %v, %v", got, err)
	}
	var recs []*kgo.Record
	at := time.UnixMilli(1_700_000_000_000)
	for i := range 20 {
		recs = append(recs, &kgo.Record{Topic: "orders", Partition: int32(i % 3), Timestamp: at.Add(time.Duration(i) * time.Second), Value: []byte{byte(i)}})
	}
	produce(t, cluster, recs...)
	got, err := c.Newest(t.Context(), "orders", 5)
	if err != nil || len(got) != 5 {
		t.Fatalf("%d records, %v", len(got), err)
	}
	for i, r := range got {
		if int(r.Value[0]) != 15+i {
			t.Errorf("record %d is number %d", i, r.Value[0])
		}
	}
}

func TestStartAtEndKeepsAnEarlierPosition(t *testing.T) {
	c, cluster := fake(t, kfake.SeedTopics(1, "orders"))
	produce(t, cluster, &kgo.Record{Topic: "orders", Value: []byte("1")}, &kgo.Record{Topic: "orders", Value: []byte("2")})
	position := func() int64 {
		t.Helper()
		if err := c.StartAtEnd(t.Context(), "g", "orders"); err != nil {
			t.Fatal(err)
		}
		o, err := c.admin.FetchOffsets(t.Context(), "g")
		if err != nil {
			t.Fatal(err)
		}
		at, _ := o.Lookup("orders", 0)
		return at.At
	}
	if got := position(); got != 2 {
		t.Fatalf("starts at %d, want the end", got)
	}
	produce(t, cluster, &kgo.Record{Topic: "orders", Value: []byte("3")})
	if got := position(); got != 2 {
		t.Errorf("moved to %d, which skips an event", got)
	}
}
