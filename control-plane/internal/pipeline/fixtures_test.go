package pipeline

import (
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"testing"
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
