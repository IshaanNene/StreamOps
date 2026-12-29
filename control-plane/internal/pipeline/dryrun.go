package pipeline

import "slices"

// DryRun predicts what a replay does with an event. Like the runner's Route, it
// sends the event through the whole pipeline again, but only along paths through
// the node it failed at, so a branch that already succeeded is not repeated.
// Both run spec/fixtures/replays.json.
type DryRun struct {
	source string
	kinds  map[string]Node
	steps  map[string]step
	next   map[string][]string
	ahead  map[string]map[string]bool // each node and everything after it
}

func NewDryRun(s Spec) (*DryRun, error) {
	d := &DryRun{kinds: map[string]Node{}, steps: map[string]step{}, next: map[string][]string{}, ahead: map[string]map[string]bool{}}
	source, _ := SourceOf(s)
	d.source = source.Id
	for _, n := range s.Nodes {
		var err error
		if d.steps[n.Id], err = newStep(n); err != nil {
			return nil, err
		}
		d.kinds[n.Id] = n
	}
	for _, e := range s.Edges {
		d.next[e[0]] = append(d.next[e[0]], e[1])
	}
	for id := range d.kinds {
		seen := map[string]bool{}
		var visit func(string)
		visit = func(at string) {
			if !seen[at] {
				seen[at] = true
				for _, to := range d.next[at] {
					visit(to)
				}
			}
		}
		visit(id)
		d.ahead[id] = seen
	}
	return d, nil
}

// Has reports whether the version has this node.
func (d *DryRun) Has(node string) bool { return d.steps[node] != nil }

// Sinks lists the version's sinks, which a dry run does not write to.
func (d *DryRun) Sinks() []string {
	out := []string{}
	for id, n := range d.kinds {
		if n.Kind == PostgresSink || n.Kind == KafkaSink {
			out = append(out, id)
		}
	}
	slices.Sort(out)
	return out
}

// Try runs an event that failed at a node. It returns the sinks that the event
// would reach, or the node that would fail it and why. No sinks and no error
// means that a filter would drop it.
func (d *DryRun) Try(failedAt string, value []byte) (sinks []string, node string, err error) {
	event, parseErr := ParseEvent(value)
	var visit func(id string, event any, passed bool) (string, error)
	visit = func(id string, event any, passed bool) (string, error) {
		if !passed && !d.ahead[id][failedAt] {
			return "", nil
		}
		kind := d.kinds[id].Kind
		keep := true
		if kind != Source && kind != KafkaSink { // they copy bytes and never look inside
			err := parseErr
			if err == nil {
				event, keep, err = d.steps[id](event)
			}
			if err != nil {
				return id, err
			}
		}
		if kind == PostgresSink || kind == KafkaSink {
			if !slices.Contains(sinks, id) {
				sinks = append(sinks, id)
			}
			return "", nil
		}
		if keep {
			for _, to := range d.next[id] {
				if node, err := visit(to, event, passed || id == failedAt); err != nil {
					return node, err
				}
			}
		}
		return "", nil
	}
	if node, err = visit(d.source, event, false); err != nil {
		return nil, node, err
	}
	return sinks, "", nil
}
