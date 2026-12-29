// Package recovery collects the events that pipelines could not process, sends
// them again on request, and finds proof of what became of each one.
package recovery

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/IshaanNene/StreamOps/control-plane/internal/store"
)

// Headers that the runner reads and writes. They match Event.java and Failure.java.
const (
	errorPrefix  = "streamops-error-"
	eventID      = "streamops-event-id"
	replayID     = "streamops-replay-id"
	replayNode   = "streamops-replay-node"
	origin       = "streamops-origin"
	originTime   = "streamops-origin-ts"
	replayPrefix = "streamops-replay-"
)

func header(r *kgo.Record, name string) string {
	for i := len(r.Headers) - 1; i >= 0; i-- {
		if r.Headers[i].Key == name {
			return string(r.Headers[i].Value)
		}
	}
	return ""
}

var traceparent = regexp.MustCompile(`^[0-9a-f]{2}-([0-9a-f]{32})-`)

// parse reads a record of a dead letter topic.
func parse(r *kgo.Record) (store.NewFailure, error) {
	ref, ok := store.ParseOrigin(header(r, errorPrefix+"origin"), clean(header(r, errorPrefix+"node")))
	version, err := uuid.Parse(header(r, errorPrefix+"version"))
	if !ok || ref.Node == "" || err != nil {
		return store.NewFailure{}, errors.New("it has no usable streamops-error headers")
	}
	f := failure(r, ref)
	if ms, err := strconv.ParseInt(header(r, errorPrefix+"origin-ts"), 10, 64); err == nil {
		f.At = timestamp(time.UnixMilli(ms))
	}
	f.VersionID, f.FailedAt = version, timestamp(r.Timestamp)
	f.explain(header(r, errorPrefix+"class"), header(r, errorPrefix+"message"))
	f.DLQPartition, f.DLQOffset = &r.Partition, &r.Offset
	if id, err := uuid.Parse(header(r, replayID)); err == nil {
		f.ReplayID, f.ReplayNode, f.Passed = &id, clean(header(r, replayNode)), header(r, errorPrefix+"passed") == "true"
	}
	return f.NewFailure, nil
}

type described struct{ store.NewFailure }

func (f *described) explain(class, message string) {
	f.Class, f.Message = clean(class), clean(message)
	f.Fingerprint = Fingerprint(f.Node, f.Class, f.Message)
}

// failure copies the event itself, without what StreamOps added on the way.
func failure(r *kgo.Record, ref store.Ref) described {
	f := described{store.NewFailure{Node: ref.Node, Topic: clean(ref.Topic), Partition: ref.Partition, Offset: ref.Offset, At: timestamp(r.Timestamp),
		Key: r.Key, Value: r.Value, EventID: clean(header(r, eventID))}}
	if f.EventID == "" {
		f.EventID = ref.Origin()
	}
	if r.Value != nil {
		size := len(r.Value)
		f.Size = &size
	}
	if m := traceparent.FindStringSubmatch(header(r, "traceparent")); m != nil {
		f.TraceID = &m[1]
	}
	for _, h := range r.Headers {
		if !strings.HasPrefix(h.Key, errorPrefix) && !strings.HasPrefix(h.Key, replayPrefix) && h.Key != origin && h.Key != originTime {
			f.Headers = append(f.Headers, store.Header{Key: clean(h.Key), Value: h.Value})
		}
	}
	return f
}

// clean makes text acceptable to PostgreSQL, which allows no zero bytes.
func clean(s string) string {
	return strings.ReplaceAll(strings.ToValidUTF8(s, "\uFFFD"), "\x00", "\uFFFD")
}

// timestamp keeps a producer's nonsense inside what PostgreSQL can store.
func timestamp(t time.Time) time.Time {
	lo, hi := time.Unix(0, 0), time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)
	if t.Before(lo) {
		return lo.UTC()
	}
	if t.After(hi) {
		return hi
	}
	return t.UTC()
}

// What differs between two events that failed for the same reason. Names in
// double quotes stay, because PostgreSQL quotes columns that way. It puts a
// value it could not read at the end, after a colon.
var values = []struct {
	find    *regexp.Regexp
	replace string
}{
	{regexp.MustCompile(`: "[^"]*"?$`), `: ?`},
	{regexp.MustCompile(`'[^']*'`), `?`},
	{regexp.MustCompile(`\b[0-9a-fA-F]{8}-[0-9a-fA-F-]{27}\b|\b[0-9a-fA-F]*[0-9][0-9a-fA-F]{15,}\b`), `#`},
	{regexp.MustCompile(`-?\d+(\.\d+)?([eE][+-]?\d+)?`), `#`},
}

// Fingerprint is the same for failures with the same cause.
func Fingerprint(node, class, message string) string {
	for _, v := range values {
		message = v.find.ReplaceAllString(message, v.replace)
	}
	sum := sha256.Sum256([]byte(node + "\n" + class + "\n" + message))
	return hex.EncodeToString(sum[:8])
}
