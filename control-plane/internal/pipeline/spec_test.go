package pipeline

import (
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
)

const good = `{"apiVersion":"streamops/v1","parallelism":2,"checkpointIntervalMs":10000,
"nodes":[
 {"id":"orders","kind":"source.kafka","config":{"topic":"orders","startFrom":"earliest"}},
 {"id":"check","kind":"validate","onError":"dlq","config":{"schema":{"type":"object","required":["order_id"]}}},
 {"id":"big","kind":"filter","config":{"expression":"event.amount_cents > 100"}},
 {"id":"price","kind":"map","onError":"fail","config":{"set":{"total_cents":"event.amount_cents - event.discount.amount_cents"}}},
 {"id":"store","kind":"sink.postgres","config":{"table":"orders","columns":["order_id","total_cents"],"key":["order_id"]}},
 {"id":"copy","kind":"sink.kafka","config":{"topic":"priced"}}],
"edges":[["orders","check"],["check","big"],["big","price"],["price","store"],["price","copy"]]}`

func parse(t *testing.T, text string) Spec {
	t.Helper()
	var s Spec
	if err := json.Unmarshal([]byte(text), &s); err != nil {
		t.Fatalf("%v in %s", err, text)
	}
	return s
}

func show(all []Issue) string {
	var b strings.Builder
	for _, i := range all {
		node, field := "-", "-"
		if i.NodeId != nil {
			node = *i.NodeId
		}
		if i.Field != nil {
			field = *i.Field
		}
		fmt.Fprintf(&b, "%s %s %s: %s\n", i.Severity, node, field, i.Message)
	}
	return b.String()
}

func TestCheckPointsAtTheMistake(t *testing.T) {
	if all := Check(parse(t, good)); len(all) > 0 {
		t.Fatalf("a good pipeline was rejected:\n%s", show(all))
	}
	for _, c := range []struct{ name, old, new, want string }{
		{"old version", "streamops/v1", "streamops/v0", "- apiVersion"},
		{"no parallelism", `"parallelism":2`, `"parallelism":0`, "- parallelism"},
		{"too frequent", `10000`, `10`, "- checkpointIntervalMs"},
		{"bad name", `"copy"`, `"Copy it"`, "Copy it id"},
		{"reserved name", `"copy"`, `"dead-letters"`, "dead-letters id"},
		{"same name", `"id":"big"`, `"id":"check"`, "check id"},
		{"unknown kind", `"kind":"filter"`, `"kind":"script"`, "big kind"},
		{"bad onError", `"onError":"dlq"`, `"onError":"ignore"`, "check onError"},
		{"onError on a source", `"kind":"source.kafka"`, `"kind":"source.kafka","onError":"dlq"`, "orders onError"},
		{"unknown setting", `"expression":`, `"expresion":`, "big config"},
		{"bad expression", `event.amount_cents > 100`, `event.amount_cents >`, "big expression"},
		{"filter without yes or no", `event.amount_cents > 100`, `1 + 1`, "big expression"},
		{"bad field expression", `event.amount_cents - event`, `nope(event) - event`, "price set.total_cents"},
		{"bad schema", `"type":"object"`, `"type":"thing"`, "check schema"},
		{"schema from the web", `"type":"object"`, `"$ref":"https://example.com/x"`, "check schema"},
		{"no topic", `"topic":"orders"`, `"topic":""`, "orders topic"},
		{"bad start", `"earliest"`, `"yesterday"`, "orders startFrom"},
		{"key is not a column", `"key":["order_id"]`, `"key":["id"]`, "store key"},
		{"own column", `["order_id","total_cents"]`, `["order_id","event_id"]`, "store columns"},
		{"second source", `"kind":"filter","config":{"expression":"event.amount_cents > 100"}`, `"kind":"source.kafka","config":{"topic":"b","startFrom":"latest"}`, "- nodes"},
		{"unknown node", `["price","copy"]`, `["price","copies"]`, "- edges"},
		{"not connected", `,["price","copy"]`, ``, "copy -"},
		{"goes nowhere", `["price","store"],["price","copy"]`, `["big","store"],["big","copy"]`, "price -"},
		{"after a sink", `["price","copy"]`, `["store","copy"]`, "store -"},
		{"into the source", `["price","copy"]`, `["price","copy"],["price","orders"]`, "orders -"},
		{"connected twice", `["price","copy"]`, `["price","copy"],["price","copy"]`, "price -"},
		{"loop", `["price","copy"]`, `["price","copy"],["price","big"]`, "big -"},
		{"itself", `["price","copy"]`, `["price","copy"],["price","price"]`, "price -"},
	} {
		t.Run(c.name, func(t *testing.T) {
			if !strings.Contains(good, c.old) {
				t.Fatalf("%s is not in the example", c.old)
			}
			got := show(Check(parse(t, strings.Replace(good, c.old, c.new, 1))))
			if !strings.Contains(got, "error "+c.want+":") {
				t.Errorf("want a problem at %q, got:\n%s", c.want, got)
			}
		})
	}
}

func TestBranchesThatMultiplyEventsAreRejected(t *testing.T) {
	s := parse(t, good)
	s.Nodes, s.Edges = s.Nodes[:1], nil
	add := func(id, kind, config string) {
		s.Nodes = append(s.Nodes, Node{Id: id, Kind: api.PipelineNodeKind(kind), Config: json.RawMessage(config)})
	}
	last := "orders"
	for i := range 16 { // 48 nodes, 65,536 paths
		a, b, join := fmt.Sprint("a", i), fmt.Sprint("b", i), fmt.Sprint("j", i)
		for _, id := range []string{a, b, join} {
			add(id, "filter", `{"expression":"true"}`)
		}
		s.Edges = append(s.Edges, []string{last, a}, []string{last, b}, []string{a, join}, []string{b, join})
		last = join
	}
	add("out", "sink.kafka", `{"topic":"x"}`)
	s.Edges = append(s.Edges, []string{last, "out"})
	if got := show(Check(s)); !strings.Contains(got, "more than 16 times") {
		t.Errorf("got %s", got)
	}
}

func TestReferencesAreChecked(t *testing.T) {
	slots := 4
	why := "it lacks event_id"
	world := World{Topics: []string{"orders", "priced"}, Slots: &slots, Tables: []api.SinkTable{
		{Name: "orders", Keys: [][]string{{"order_id"}}, Columns: []api.SinkColumn{{Name: "order_id", Required: true}, {Name: "total_cents", Required: true}, {Name: "event_id", Required: true}, {Name: "event_ts", Required: true}}},
		{Name: "legacy", Problem: &why}}}
	if got := show(CheckAgainst(parse(t, good), "p", world)); got != "" {
		t.Fatalf("a good pipeline was rejected:\n%s", got)
	}
	for _, c := range []struct{ old, new, want string }{
		{`"topic":"orders"`, `"topic":"order"`, "error orders topic"},
		{`"topic":"priced"`, `"topic":"orders"`, "error copy topic: It would write to the topic that the pipeline reads"},
		{`"topic":"priced"`, `"topic":"p.dlq"`, "error copy topic"},
		{`"parallelism":2`, `"parallelism":5`, "error - parallelism"},
		{`"table":"orders"`, `"table":"nope"`, "error store table"},
		{`"table":"orders"`, `"table":"legacy"`, "error store table: it lacks event_id"},
		{`["order_id","total_cents"]`, `["order_id"]`, "error store columns: total_cents cannot be empty"},
		{`["order_id","total_cents"]`, `["order_id","total_cents","color"]`, `error store columns: orders has no column called "color"`},
		{`"key":["order_id"]`, `"key":["total_cents"]`, "error store key"},
	} {
		if got := show(CheckAgainst(parse(t, strings.Replace(good, c.old, c.new, 1)), "p", world)); !strings.Contains(got, c.want) {
			t.Errorf("%s: want %q, got:\n%s", c.new, c.want, got)
		}
	}
	all := CheckAgainst(parse(t, good), "p", World{})
	if len(Errors(all)) > 0 || len(all) != 4 {
		t.Errorf("services that are down must give warnings, not errors:\n%s", show(all))
	}
}

func TestPreviewCountsWhatEachNodeDid(t *testing.T) {
	var records []*kgo.Record
	for i, v := range []string{
		`{"order_id":"a","amount_cents":1000,"discount":{"amount_cents":100}}`,
		`{"order_id":"b","amount_cents":50}`,   // filtered out
		`{"order_id":"c","amount_cents":2000}`, // no discount
		`{"amount_cents":1000}`,                // fails the schema
		`{"order_id":`,                         // not JSON
	} {
		records = append(records, &kgo.Record{Topic: "orders", Partition: 1, Offset: int64(i), Value: []byte(v)})
	}
	got, err := Preview(parse(t, good), records, time.Now().Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, n := range got.Nodes {
		fmt.Fprintf(&b, "%s %d %d %d\n", n.NodeId, n.Received, n.Passed, n.Failed)
	}
	if want := "orders 5 5 0\ncheck 5 3 2\nbig 3 2 0\nprice 2 1 1\nstore 1 1 0\ncopy 1 1 0\n"; b.String() != want {
		t.Errorf("got\n%swant\n%s", b.String(), want)
	}
	if p := got.Nodes[3]; *p.ErrorOrigin != "orders:1:2" || !strings.Contains(*p.Error, "total_cents") || !strings.Contains(*p.Sample, `"total_cents":900`) {
		t.Errorf("price: %s at %s, sample %s", *p.Error, *p.ErrorOrigin, *p.Sample)
	}
	if late, _ := Preview(parse(t, good), records, time.Now().Add(-time.Second)); late.Events != 0 {
		t.Error("the deadline was ignored")
	}
}

// The specification shows an example. It has to be one that works.
func TestExampleInTheDocsIsValid(t *testing.T) {
	doc, err := os.ReadFile("../../../docs/SPEC.md")
	if err != nil {
		t.Fatal(err)
	}
	found := regexp.MustCompile("(?s)### 4.1 Spec.*?```json\n(.*?)```").FindSubmatch(doc)
	if found == nil {
		t.Fatal("section 4.1 has no example")
	}
	if all := Check(parse(t, string(found[1]))); len(all) > 0 {
		t.Error(show(all))
	}
}
