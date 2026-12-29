package recovery

import (
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/store"
)

func headers(kv ...string) (out []kgo.RecordHeader) {
	for i := 0; i < len(kv); i += 2 {
		out = append(out, kgo.RecordHeader{Key: kv[i], Value: []byte(kv[i+1])})
	}
	return out
}

func TestParse(t *testing.T) {
	version, replay := uuid.New(), uuid.New()
	trace := strings.Repeat("ab", 16)
	r := &kgo.Record{Partition: 0, Offset: 9, Timestamp: time.UnixMilli(5000), Key: []byte("k"), Value: []byte("{}"), Headers: headers(
		"mine", "\x00\xff", "traceparent", "00-"+trace+"-"+strings.Repeat("c", 16)+"-01", "streamops-event-id", "e\x001",
		"streamops-error-node", "price", "streamops-error-class", "bad\x00", "streamops-error-message", "no such key: 'discount'",
		"streamops-error-version", version.String(), "streamops-error-origin", "orders:3:42", "streamops-error-origin-ts", "1000",
		"streamops-replay-id", replay.String(), "streamops-replay-node", "price", "streamops-origin", "orders:3:42", "streamops-origin-ts", "1000", "streamops-error-passed", "true")}
	f, err := parse(r)
	if err != nil {
		t.Fatal(err)
	}
	if f.Node != "price" || f.Topic != "orders" || f.Partition != 3 || f.Offset != 42 || f.VersionID != version || !f.At.Equal(time.UnixMilli(1000)) ||
		!f.FailedAt.Equal(r.Timestamp) || f.EventID != "e\uFFFD1" || f.Class != "bad\uFFFD" || *f.TraceID != trace || *f.Size != 2 || *f.DLQOffset != 9 {
		t.Errorf("got %+v", f)
	}
	if *f.ReplayID != replay || f.ReplayNode != "price" || !f.Passed {
		t.Errorf("replay %v at %s, passed %v", f.ReplayID, f.ReplayNode, f.Passed)
	}
	// Only the event's own headers are kept, with their exact bytes.
	if len(f.Headers) != 3 || f.Headers[0].Key != "mine" || string(f.Headers[0].Value) != "\x00\xff" {
		t.Errorf("headers %v", f.Headers)
	}
	for _, drop := range []string{"node", "version", "origin"} {
		bad := &kgo.Record{}
		for _, h := range r.Headers {
			if h.Key != errorPrefix+drop {
				bad.Headers = append(bad.Headers, h)
			}
		}
		if _, err := parse(bad); err == nil {
			t.Errorf("accepted without its %s", drop)
		}
	}
	if f, _ := parse(&kgo.Record{Timestamp: time.UnixMilli(-1 << 60), Headers: r.Headers[3:9]}); f.EventID != "orders:3:42" || f.Size != nil || f.FailedAt.Unix() != 0 {
		t.Errorf("got %+v", f)
	}
}

func TestReplayRecord(t *testing.T) {
	id := uuid.New()
	i := store.Item{Ref: store.Ref{Topic: "orders", Partition: 3, Offset: 42, Node: "price"}, At: time.UnixMilli(1000)}
	i.Payload, i.Headers = []byte("{}"), []store.Header{{Key: "mine", Value: []byte{0}}}
	r := record("x.replay", id, i)
	if got, ok := replayed(r, id); !ok || got != i.Ref {
		t.Errorf("got %+v, %v", got, ok)
	}
	if _, ok := replayed(r, uuid.New()); ok {
		t.Error("it was taken for another replay's")
	}
	if !r.Timestamp.IsZero() || header(r, originTime) != "1000" || header(r, "mine") != "\x00" {
		t.Errorf("got %+v", r)
	}
}

func TestFingerprint(t *testing.T) {
	for _, x := range []struct {
		a, b string
		same bool
	}{
		{"Expected 12 but got 7", "Expected 3 but got -1.5e3", true},
		{"no order 550e8400-e29b-41d4-a716-446655440000", "no order 6ba7b810-9dad-11d1-80b4-00c04fd430c8", true},
		{"cannot read 'abc'", "cannot read 'x y'", true},
		{`invalid input syntax for type bigint: "abc"`, `invalid input syntax for type bigint: "7x"`, true},
		{`null value in column "total"`, `null value in column "event_id"`, false},
		{"no such key: discount", "no such key: amount", false},
	} {
		if same := Fingerprint("n", "c", x.a) == Fingerprint("n", "c", x.b); same != x.same {
			t.Errorf("%q and %q: same is %v", x.a, x.b, same)
		}
	}
	if Fingerprint("a", "c", "m") == Fingerprint("b", "c", "m") || Fingerprint("a", "c", "m") == Fingerprint("a", "d", "m") {
		t.Error("the node and class must count")
	}
}

func TestDecide(t *testing.T) {
	for _, x := range []struct {
		name     string
		expected []string
		found    map[string]string
		want     api.ReplayItemState
	}{
		{"a filter drops it", nil, nil, api.ReplayItemStateFiltered},
		{"no trace of it", []string{"a"}, nil, api.ReplayItemStateUnconfirmed},
		{"one sink is missing", []string{"a", "b"}, map[string]string{"a": "applied"}, api.ReplayItemStateUnconfirmed},
		{"written", []string{"a"}, map[string]string{"a": "applied"}, api.ReplayItemStateApplied},
		{"written in one of two", []string{"a", "b"}, map[string]string{"a": "superseded", "b": "applied"}, api.ReplayItemStateApplied},
		{"it was there already", []string{"a", "b"}, map[string]string{"a": "superseded", "b": "superseded"}, api.ReplayItemStateSuperseded},
	} {
		if got, why := decide(x.expected, x.found); got != x.want || (why != "") != (got == api.ReplayItemStateUnconfirmed) {
			t.Errorf("%s: got %s (%s)", x.name, got, why)
		}
	}
}
