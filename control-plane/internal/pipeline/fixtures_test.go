package pipeline

import (
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
)

func fixtures[T any](t *testing.T, name string) []T {
	t.Helper()
	b, err := os.ReadFile("../../../spec/fixtures/" + name)
	if err != nil {
		t.Fatal(err)
	}
	var f struct{ Cases []T }
	if err := json.Unmarshal(b, &f); err != nil {
		t.Fatal(err)
	}
	return f.Cases
}

func wantEventError(t *testing.T, got any, err error) {
	t.Helper()
	var bad *EventError
	if !errors.As(err, &bad) {
		t.Errorf("got %#v and error %v, want the event to fail", got, err)
	}
}

// The runner runs the same files, so a dry run predicts what a deployed pipeline does.
func TestExpressionFixtures(t *testing.T) {
	for _, c := range fixtures[struct {
		Expr, Event     string
		Result          json.RawMessage
		Error, Rejected bool
	}](t, "expressions.json") {
		t.Run(c.Expr+" on "+c.Event, func(t *testing.T) {
			e, err := Compile(c.Expr)
			if (err != nil) != c.Rejected {
				t.Fatalf("compile error %v, want rejected=%v", err, c.Rejected)
			}
			if c.Rejected {
				return
			}
			var got any
			event, err := ParseEvent([]byte(c.Event))
			if err == nil {
				got, err = e.Eval(event)
			}
			if c.Error {
				wantEventError(t, got, err)
				return
			}
			want, _ := ParseEvent(c.Result)
			if err != nil || !reflect.DeepEqual(got, want) {
				t.Errorf("got %#v (%v), want %#v", got, err, want)
			}
		})
	}
}

func TestSchemaFixtures(t *testing.T) {
	for _, c := range fixtures[struct {
		Schema          json.RawMessage
		Event           string
		Valid, Rejected bool
	}](t, "schemas.json") {
		t.Run(string(c.Schema)+" on "+c.Event, func(t *testing.T) {
			s, err := CompileSchema(c.Schema)
			if (err != nil) != c.Rejected {
				t.Fatalf("compile error %v, want rejected=%v", err, c.Rejected)
			}
			if c.Rejected {
				return
			}
			event, err := ParseEvent([]byte(c.Event))
			if err == nil {
				err = s.Check(event)
			}
			if c.Valid && err != nil {
				t.Error(err)
			} else if !c.Valid {
				wantEventError(t, nil, err)
			}
		})
	}
}

func TestReplayFixtures(t *testing.T) {
	var f struct {
		Graphs map[string]struct{ Nodes, Edges []string }
		Cases  []struct {
			Graph, Event string
			FailedAt     string `json:"failed_at"`
			FailsAt      string `json:"fails_at"`
			Sinks        []string
		}
	}
	b, err := os.ReadFile("../../../spec/fixtures/replays.json")
	if err == nil {
		err = json.Unmarshal(b, &f)
	}
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range f.Cases {
		t.Run(c.Graph+" "+c.FailedAt+" "+c.Event, func(t *testing.T) {
			var s Spec
			for _, n := range f.Graphs[c.Graph].Nodes {
				part := strings.SplitN(n, " ", 3)
				node := Node{Id: part[0], Kind: api.PipelineNodeKind(part[1]), Config: json.RawMessage(`{}`)}
				switch node.Kind {
				case Filter:
					node.Config, _ = json.Marshal(FilterConfig{part[2]})
				case Map:
					node.Config, _ = json.Marshal(MapConfig{map[string]string{"x": part[2]}})
				}
				s.Nodes = append(s.Nodes, node)
			}
			for _, e := range f.Graphs[c.Graph].Edges {
				s.Edges = append(s.Edges, strings.Fields(e))
			}
			d, err := NewDryRun(s)
			if err != nil {
				t.Fatal(err)
			}
			sinks, node, err := d.Try(c.FailedAt, []byte(c.Event))
			slices.Sort(sinks)
			if node != c.FailsAt || (err != nil) != (c.FailsAt != "") || !slices.Equal(sinks, c.Sinks) {
				t.Errorf("reached %v, failed at %q (%v)", sinks, node, err)
			}
		})
	}
}
