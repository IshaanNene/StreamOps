// Package pipeline checks and tries out pipeline specs. The runner executes
// them; both must agree on what a spec means.
package pipeline

import (
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
)

type (
	Spec  = api.PipelineSpec
	Node  = api.PipelineNode
	Issue = api.PipelineIssue
)

const (
	Source       = api.SourceKafka
	Validate     = api.Validate
	Filter       = api.Filter
	Map          = api.Map
	PostgresSink = api.SinkPostgres
	KafkaSink    = api.SinkKafka
)

type SourceConfig struct {
	Topic     string `json:"topic"`
	StartFrom string `json:"startFrom"`
}

type ValidateConfig struct {
	Schema json.RawMessage `json:"schema"`
}

type FilterConfig struct {
	Expression string `json:"expression"`
}

type MapConfig struct {
	Set map[string]string `json:"set"`
}

type PostgresConfig struct {
	Table   string   `json:"table"`
	Columns []string `json:"columns"`
	Key     []string `json:"key"`
	Mode    string   `json:"mode,omitempty"`
}

type KafkaConfig struct {
	Topic string `json:"topic"`
}

func Config[T any](n Node) (T, error) {
	var c T
	d := json.NewDecoder(bytes.NewReader(n.Config))
	d.DisallowUnknownFields()
	err := d.Decode(&c)
	return c, err
}

var nodeID = regexp.MustCompile(`^[a-z0-9][a-z0-9_-]{0,39}$`)

// DeadLetterTopic is where a pipeline sends events it cannot process.
func DeadLetterTopic(slug string) string { return slug + ".dlq" }

// ReplayTopic is where failed events are sent again. Only this pipeline reads it.
func ReplayTopic(slug string) string { return slug + ".replay" }

// Group is the pipeline's consumer group.
func Group(slug string) string { return "streamops." + slug }

type issues []Issue

func (l *issues) add(node, field, format string, args ...any) {
	i := Issue{Severity: api.Error, Message: fmt.Sprintf(format, args...)}
	if node != "" {
		i.NodeId = &node
	}
	if field != "" {
		i.Field = &field
	}
	*l = append(*l, i)
}

// Check finds everything wrong with a spec that needs no other service.
func Check(s Spec) []Issue {
	out := issues{}
	if s.ApiVersion != api.Streamopsv1 {
		out.add("", "apiVersion", "apiVersion must be streamops/v1.")
	}
	if s.Parallelism < 1 || s.Parallelism > 128 {
		out.add("", "parallelism", "Parallelism must be between 1 and 128.")
	}
	if s.CheckpointIntervalMs < 1000 || s.CheckpointIntervalMs > 600_000 {
		out.add("", "checkpointIntervalMs", "The checkpoint interval must be between 1 and 600 seconds.")
	}
	if len(s.Nodes) > 50 || len(s.Edges) > 200 {
		out.add("", "nodes", "A pipeline can have up to 50 nodes and 200 connections.")
		return out
	}

	nodes := map[string]Node{}
	sources := 0
	for _, n := range s.Nodes {
		if !nodeID.MatchString(n.Id) || n.Id == "dead-letters" {
			out.add(n.Id, "id", "Use 1 to 40 lowercase letters, digits, hyphens or underscores for the name. dead-letters is reserved.")
		}
		if _, twice := nodes[n.Id]; twice {
			out.add(n.Id, "id", "Two nodes are called %q.", n.Id)
		}
		nodes[n.Id] = n
		if n.Kind == Source {
			sources++
		}
		checkNode(&out, n)
	}
	if sources != 1 {
		out.add("", "nodes", "A pipeline needs exactly one Kafka source. This one has %d.", sources)
	}
	checkGraph(&out, s, nodes)
	return out
}

func checkNode(out *issues, n Node) {
	if n.OnError != nil && *n.OnError != api.Dlq && *n.OnError != api.Fail {
		out.add(n.Id, "onError", "onError must be dlq or fail.")
	}
	if n.OnError != nil && (n.Kind == Source || n.Kind == KafkaSink) {
		out.add(n.Id, "onError", "This node cannot fail on a single event, so it has no onError.")
	}
	bad := func(err error) { out.add(n.Id, "config", "The settings cannot be read: %v.", err) }
	switch n.Kind {
	case Source:
		c, err := Config[SourceConfig](n)
		if err != nil {
			bad(err)
			return
		}
		if c.Topic == "" {
			out.add(n.Id, "topic", "Choose a topic.")
		}
		if c.StartFrom != "earliest" && c.StartFrom != "latest" {
			out.add(n.Id, "startFrom", "startFrom must be earliest or latest.")
		}
	case Validate:
		c, err := Config[ValidateConfig](n)
		if err != nil {
			bad(err)
		} else if len(c.Schema) == 0 {
			out.add(n.Id, "schema", "Add a JSON Schema.")
		} else if _, err := CompileSchema(c.Schema); err != nil {
			out.add(n.Id, "schema", "Not a valid JSON Schema: %v", err)
		}
	case Filter:
		c, err := Config[FilterConfig](n)
		if err != nil {
			bad(err)
		} else if e, err := Compile(c.Expression); err != nil {
			out.add(n.Id, "expression", "%v", err)
		} else if !e.Bool {
			out.add(n.Id, "expression", "The expression must give true or false.")
		}
	case Map:
		c, err := Config[MapConfig](n)
		if err != nil {
			bad(err)
			return
		}
		if len(c.Set) == 0 {
			out.add(n.Id, "set", "Set at least one field.")
		}
		for _, field := range slices.Sorted(maps.Keys(c.Set)) {
			if field == "" {
				out.add(n.Id, "set", "A field has no name.")
			}
			if _, err := Compile(c.Set[field]); err != nil {
				out.add(n.Id, "set."+field, "%v", err)
			}
		}
	case PostgresSink:
		c, err := Config[PostgresConfig](n)
		if err != nil {
			bad(err)
			return
		}
		if c.Table == "" {
			out.add(n.Id, "table", "Choose a table.")
		}
		if c.Mode != "" && c.Mode != "upsert" {
			out.add(n.Id, "mode", "Only upsert is supported.")
		}
		if len(c.Columns) == 0 {
			out.add(n.Id, "columns", "Choose the columns to write.")
		}
		if len(c.Key) == 0 {
			out.add(n.Id, "key", "Choose the key that identifies a row.")
		}
		for i, col := range c.Columns {
			if col == "event_id" || col == "event_ts" {
				out.add(n.Id, "columns", "%s is always written from the event's headers, so leave it out.", col)
			} else if slices.Contains(c.Columns[:i], col) {
				out.add(n.Id, "columns", "%s is listed twice.", col)
			}
		}
		for _, k := range c.Key {
			if !slices.Contains(c.Columns, k) {
				out.add(n.Id, "key", "%s is part of the key, so it must also be a column.", k)
			}
		}
	case KafkaSink:
		c, err := Config[KafkaConfig](n)
		if err != nil {
			bad(err)
		} else if c.Topic == "" {
			out.add(n.Id, "topic", "Choose a topic.")
		}
	default:
		out.add(n.Id, "kind", "%q is not a kind of node.", n.Kind)
	}
}

// maxCopies limits how often one event may reach a node. Branches that split and
// join again multiply events, and a chain of them does so exponentially.
const maxCopies = 16

func isSink(n Node) bool { return n.Kind == PostgresSink || n.Kind == KafkaSink }

func checkGraph(out *issues, s Spec, nodes map[string]Node) {
	in, next := map[string]int{}, map[string][]string{}
	seen := map[string]bool{}
	for _, e := range s.Edges {
		if len(e) != 2 {
			out.add("", "edges", "A connection must name two nodes.")
			continue
		}
		from, okFrom := nodes[e[0]]
		to, okTo := nodes[e[1]]
		switch key := e[0] + " " + e[1]; {
		case !okFrom || !okTo:
			out.add("", "edges", "The connection from %q to %q names a node that does not exist.", e[0], e[1])
			continue
		case seen[key]:
			out.add(from.Id, "", "It is connected to %s twice.", to.Id)
			continue
		case to.Kind == Source:
			out.add(to.Id, "", "A source cannot receive events from %s.", from.Id)
		case isSink(from):
			out.add(from.Id, "", "A sink cannot pass events on to %s.", to.Id)
		default:
			seen[key] = true
		}
		in[to.Id]++
		next[from.Id] = append(next[from.Id], to.Id)
	}
	for _, n := range s.Nodes {
		if n.Kind != Source && in[n.Id] == 0 {
			out.add(n.Id, "", "Nothing is connected to it, so it would never receive an event.")
		}
		if !isSink(n) && len(next[n.Id]) == 0 {
			out.add(n.Id, "", "Its events go nowhere. Connect it to a sink.")
		}
	}
	// Taking away nodes with nothing before them leaves only cycles, and what follows them.
	left := maps.Clone(in)
	var free []string
	copies := map[string]int{}
	for id := range nodes {
		if left[id] == 0 {
			free = append(free, id)
			copies[id] = 1
		}
	}
	done := 0
	for ; len(free) > 0; done++ {
		id := free[0]
		free = free[1:]
		if copies[id] > maxCopies {
			out.add(id, "", "Its inputs join so many branches that each event would arrive more than %d times.", maxCopies)
			return
		}
		for _, to := range next[id] {
			copies[to] += copies[id]
			if left[to]--; left[to] == 0 {
				free = append(free, to)
			}
		}
	}
	if done == len(nodes) {
		return
	}
	stuck := map[string]bool{}
	for id := range nodes {
		stuck[id] = left[id] > 0
	}
	// Nodes that only come after a loop are not part of it.
	for again := true; again; {
		again = false
		for id := range nodes {
			if stuck[id] && !slices.ContainsFunc(next[id], func(to string) bool { return stuck[to] }) {
				stuck[id], again = false, true
			}
		}
	}
	maps.DeleteFunc(stuck, func(_ string, in bool) bool { return !in })
	loop := slices.Sorted(maps.Keys(stuck))
	out.add(loop[0], "", "The connections form a loop through %s.", strings.Join(loop, ", "))
}

// SourceOf returns the source node. Call it only on a spec that passed Check.
func SourceOf(s Spec) (Node, SourceConfig) {
	for _, n := range s.Nodes {
		if n.Kind == Source {
			c, _ := Config[SourceConfig](n)
			return n, c
		}
	}
	return Node{}, SourceConfig{}
}

// World is what a spec refers to outside itself. A nil field was not reachable.
type World struct {
	Topics []string
	Tables []api.SinkTable
	Slots  *int
}

// CheckAgainst finds references that would make a deployed job fail.
func CheckAgainst(s Spec, slug string, w World) []Issue {
	out := issues{}
	unknown := func(node, field, service, what string) {
		out.add(node, field, "%s could not be reached, so %s was not checked.", service, what)
		out[len(out)-1].Severity = api.Warning
	}
	if w.Slots == nil {
		unknown("", "parallelism", "Flink's TaskManager", "whether it has room for this pipeline")
	} else if s.Parallelism > *w.Slots {
		out.add("", "parallelism", "Parallelism is %d, but Flink has only %d slots.", s.Parallelism, *w.Slots)
	}
	_, source := SourceOf(s)
	for _, n := range s.Nodes {
		switch n.Kind {
		case Source, KafkaSink:
			topic := source.Topic
			if n.Kind == KafkaSink {
				c, _ := Config[KafkaConfig](n)
				if topic = c.Topic; topic == source.Topic {
					out.add(n.Id, "topic", "It would write to the topic that the pipeline reads, and never end.")
				}
			}
			switch {
			case topic == "":
			case slug != "" && topic == DeadLetterTopic(slug):
				out.add(n.Id, "topic", "%s holds this pipeline's own failed events.", topic)
			case slug != "" && topic == ReplayTopic(slug):
				out.add(n.Id, "topic", "%s is only for this pipeline's own replays.", topic)
			case w.Topics == nil:
				unknown(n.Id, "topic", "Kafka", "this topic")
			case !slices.Contains(w.Topics, topic):
				out.add(n.Id, "topic", "There is no topic called %q.", topic)
			}
		case PostgresSink:
			c, err := Config[PostgresConfig](n)
			if err != nil || c.Table == "" {
				continue
			}
			if w.Tables == nil {
				unknown(n.Id, "table", "The sink database", "this table")
				continue
			}
			i := slices.IndexFunc(w.Tables, func(t api.SinkTable) bool { return t.Name == c.Table })
			if i < 0 {
				out.add(n.Id, "table", "There is no table called %q in the sink database.", c.Table)
				continue
			}
			checkTable(&out, n.Id, c, w.Tables[i])
		}
	}
	return out
}

func checkTable(out *issues, node string, c PostgresConfig, t api.SinkTable) {
	if t.Problem != nil {
		out.add(node, "table", "%s", *t.Problem)
		return
	}
	known := map[string]bool{}
	for _, col := range t.Columns {
		known[col.Name] = true
		if col.Required && col.Name != "event_id" && col.Name != "event_ts" && !slices.Contains(c.Columns, col.Name) {
			out.add(node, "columns", "%s cannot be empty, so it must be one of the columns.", col.Name)
		}
	}
	for _, col := range c.Columns {
		if !known[col] {
			out.add(node, "columns", "%s has no column called %q.", c.Table, col)
		}
	}
	key := slices.Sorted(slices.Values(c.Key))
	if len(key) > 0 && !slices.ContainsFunc(t.Keys, func(k []string) bool { return slices.Equal(slices.Sorted(slices.Values(k)), key) }) {
		out.add(node, "key", "%s has no primary key or unique constraint on %s.", c.Table, strings.Join(c.Key, ", "))
	}
}

// Errors keeps the issues that stop a deploy.
func Errors(all []Issue) []Issue {
	return slices.DeleteFunc(slices.Clone(all), func(i Issue) bool { return i.Severity != api.Error })
}
