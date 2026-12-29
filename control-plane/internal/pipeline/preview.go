package pipeline

import (
	"encoding/json"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
)

const sampleBytes = 4096

type step func(any) (event any, keep bool, err error)

func newStep(n Node) (step, error) {
	switch n.Kind {
	case Validate:
		c, err := Config[ValidateConfig](n)
		if err != nil {
			return nil, err
		}
		s, err := CompileSchema(c.Schema)
		if err != nil {
			return nil, err
		}
		return func(e any) (any, bool, error) { return e, true, s.Check(e) }, nil
	case Filter:
		c, err := Config[FilterConfig](n)
		if err != nil {
			return nil, err
		}
		x, err := Compile(c.Expression)
		if err != nil {
			return nil, err
		}
		return func(e any) (any, bool, error) {
			v, err := x.Eval(e)
			keep, ok := v.(bool)
			if err == nil && !ok {
				err = &EventError{"expression_result", "The filter must give true or false."}
			}
			return e, keep, err
		}, nil
	case Map:
		c, err := Config[MapConfig](n)
		if err != nil {
			return nil, err
		}
		set := map[string]*Expression{}
		for f, source := range c.Set {
			if set[f], err = Compile(source); err != nil {
				return nil, err
			}
		}
		return func(e any) (any, bool, error) {
			object, ok := e.(map[string]any)
			if !ok {
				return nil, false, &EventError{"not_an_object", "The event is not a JSON object, so no field can be set."}
			}
			out := maps.Clone(object)
			for f, x := range set {
				v, err := x.Eval(e)
				if err != nil {
					return nil, false, fmt.Errorf("%s: %w", f, err)
				}
				out[f] = v
			}
			return out, true, nil
		}, nil
	}
	return func(e any) (any, bool, error) {
		if _, ok := e.(map[string]any); !ok && n.Kind == PostgresSink {
			return nil, false, &EventError{"not_an_object", "The event is not a JSON object."}
		}
		return e, true, nil
	}, nil
}

// Preview runs records, oldest first, through a spec that passed Check. It stops
// starting new records at the deadline, so a slow expression cannot hold it up.
func Preview(s Spec, records []*kgo.Record, deadline time.Time) (api.PipelinePreview, error) {
	steps, at, next := map[string]step{}, map[string]*api.NodePreview{}, map[string][]string{}
	out := api.PipelinePreview{Nodes: make([]api.NodePreview, len(s.Nodes))}
	for i, n := range s.Nodes {
		var err error
		if steps[n.Id], err = newStep(n); err != nil {
			return out, err
		}
		out.Nodes[i].NodeId = n.Id
		at[n.Id] = &out.Nodes[i]
	}
	for _, e := range s.Edges {
		next[e[0]] = append(next[e[0]], e[1])
	}
	source, _ := SourceOf(s)

	for _, r := range records {
		if time.Now().After(deadline) {
			break
		}
		out.Events++
		event, parseErr := ParseEvent(r.Value)
		var visit func(id string, event any, changed bool)
		visit = func(id string, event any, changed bool) {
			p := at[id]
			p.Received++
			kind := kindOf(s, id)
			var keep bool
			var err error
			switch {
			case kind == Source || kind == KafkaSink:
				keep = true // they copy bytes and never look inside
			case parseErr != nil:
				err = parseErr
			default:
				event, keep, err = steps[id](event)
			}
			if err != nil {
				if p.Failed++; p.Error == nil {
					text, origin := err.Error(), fmt.Sprintf("%s:%d:%d", r.Topic, r.Partition, r.Offset)
					p.Error, p.ErrorOrigin = &text, &origin
				}
				return
			}
			if !keep {
				return
			}
			p.Passed++
			sample := cut(r.Value)
			if changed = changed || kind == Map; changed {
				b, _ := json.Marshal(event)
				sample = cut(b)
			}
			p.Sample = &sample
			for _, to := range next[id] {
				visit(to, event, changed)
			}
		}
		visit(source.Id, event, false)
	}
	return out, nil
}

func kindOf(s Spec, id string) api.PipelineNodeKind {
	for _, n := range s.Nodes {
		if n.Id == id {
			return n.Kind
		}
	}
	return ""
}

func cut(b []byte) string {
	return strings.ToValidUTF8(string(b[:min(len(b), sampleBytes)]), "\uFFFD")
}
