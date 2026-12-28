package assistant

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
)

// server replays one canned response for each request and records them.
type server struct {
	*httptest.Server
	bodies  []map[string]any
	headers []http.Header
}

func serve(t *testing.T, replies ...string) *server {
	s := &server{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/models") {
			fmt.Fprint(w, `{"data":[{"id":"nomic-embed-text"},{"id":"qwen"},{"id":"big-cloud"}]}`)
			return
		}
		b, _ := io.ReadAll(r.Body)
		var body map[string]any
		_ = json.Unmarshal(b, &body)
		s.bodies, s.headers = append(s.bodies, body), append(s.headers, r.Header.Clone())
		reply := replies[min(len(s.bodies), len(replies))-1]
		if code, text, ok := strings.Cut(reply, "!"); ok && len(code) == 3 {
			var status int
			fmt.Sscan(code, &status)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			fmt.Fprint(w, text)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, reply)
	}))
	t.Cleanup(s.Close)
	return s
}

func testTools() []Tool {
	return []Tool{
		{Name: "get_topic", Title: "Topic", Params: []string{"topic"}, Required: []string{"topic"},
			describe: func(a Args) (string, string) { return "Looked at " + a.Topic, "/kafka/topics/" + a.Topic },
			run: func(_ context.Context, a Args) (any, error) {
				if a.Topic == "gone" {
					return nil, apperr.NotFound("Topic")
				}
				return map[string]int{"messages": 42}, nil
			}},
		{Name: "read_messages", Title: "Messages", Params: []string{"topic"}, Required: []string{"topic"}, ReadsMessages: true,
			describe: func(Args) (string, string) { return "Read messages", "" },
			run:      func(context.Context, Args) (any, error) { return strings.Repeat("é", maxResult), nil }},
	}
}

type events struct {
	text    string
	lookups []api.AssistantLookup
}

func ask(t *testing.T, cfg Config, question string) (events, error) {
	t.Helper()
	s, err := New(cfg, testTools())
	if err != nil {
		t.Fatal(err)
	}
	page := "/kafka"
	answer, err := s.Reply(t.Context(), api.ChatRequest{Page: &page, Messages: []api.ChatMessage{
		{Role: api.User, Text: "Hi"}, {Role: api.Assistant, Text: "Hello"}, {Role: api.User, Text: question}}})
	if err != nil {
		return events{}, err
	}
	var got events
	err = answer(func(event string, v any) error {
		switch event {
		case "text":
			got.text += v.(map[string]string)["text"]
		case "lookup":
			got.lookups = append(got.lookups, v.(api.AssistantLookup))
		}
		return nil
	})
	return got, err
}

func sse(chunks ...string) string {
	return "data: " + strings.Join(chunks, "\n\ndata: ") + "\n\ndata: [DONE]\n\n"
}

func toolNames(body map[string]any) []string {
	var names []string
	for _, v := range body["tools"].([]any) {
		m := v.(map[string]any)
		if f, ok := m["function"].(map[string]any); ok {
			m = f
		}
		names = append(names, m["name"].(string))
	}
	return names
}

func TestOpenAIFormat(t *testing.T) {
	s := serve(t,
		// One call split over pieces, as OpenAI sends it, and one sent whole.
		sse(`{"choices":[{"delta":{"content":"Checking."}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"a","function":{"name":"get_topic","arguments":"{\"to"}}]}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"pic\":\"orders\"}"}}]}}]}`,
			`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"b","function":{"name":"get_topic","arguments":"{\"topic\":\"gone\"}"}}]},"finish_reason":"tool_calls"}]}`),
		sse(`{"choices":[{"delta":{"content":"It has "}}]}`, `{"choices":[{"delta":{"content":"42."},"finish_reason":"stop"}]}`, `{"choices":[],"usage":{}}`))
	got, err := ask(t, Config{Provider: "openai", BaseURL: s.URL + "/v1/", APIKey: "k"}, "How many?")
	if err != nil {
		t.Fatal(err)
	}
	if got.text != "Checking.\n\nIt has 42." {
		t.Errorf("text = %q", got.text)
	}
	if len(got.lookups) != 2 || got.lookups[0].Label != "Looked at orders" || *got.lookups[0].Href != "/kafka/topics/orders" || got.lookups[1].Error == nil {
		t.Errorf("lookups = %+v", got.lookups)
	}
	if s.headers[0].Get("Authorization") != "Bearer k" || s.bodies[0]["model"] != "qwen" {
		t.Errorf("key or default model not sent: %v %v", s.headers[0], s.bodies[0]["model"])
	}
	msgs := s.bodies[1]["messages"].([]any)
	last := msgs[len(msgs)-2:]
	if a, b := last[0].(map[string]any), last[1].(map[string]any); a["tool_call_id"] != "a" || a["content"] != `{"messages":42}` ||
		b["tool_call_id"] != "b" || !strings.HasPrefix(b["content"].(string), "Error: ") {
		t.Errorf("results = %v", last)
	}
	if q := msgs[3].(map[string]any)["content"].(string); !strings.Contains(q, "How many?") || !strings.Contains(q, "page /kafka") {
		t.Errorf("question = %q", q)
	}
}

func TestFailuresAreExplained(t *testing.T) {
	for _, c := range []struct{ name, reply, want string }{
		{"no tool support", `400!{"error":{"message":"registry/x does not support tools"}}`, "doesn't support tools"},
		{"bad key", `401!{"error":"nope"}`, "STREAMOPS_LLM_API_KEY"},
		{"other", `500!{"error":"out of memory"}`, "status 500. out of memory"},
		{"cut connection", "data: {\"choices\":[{\"delta\":{\"content\":\"It\"}}]}\n\n", "closed before"},
		{"error in stream", "data: {\"error\":{\"message\":\"overloaded\"}}\n\n", "overloaded"},
		{"length", sse(`{"choices":[{"delta":{"content":"It"},"finish_reason":"length"}]}`), "length limit"},
		{"empty", sse(`{"choices":[{"delta":{},"finish_reason":"stop"}]}`), "empty answer"},
		{"never answers", sse(`{"choices":[{"delta":{"tool_calls":[{"id":"a","function":{"name":"nope","arguments":""}}]},"finish_reason":"tool_calls"}]}`), "kept looking"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := ask(t, Config{Provider: "ollama", OllamaURL: serve(t, c.reply).URL}, "?")
			if err == nil || !strings.Contains(apperr.From(err).Detail, c.want) {
				t.Errorf("err = %v, want %q", err, c.want)
			}
		})
	}
}

func TestMessagesStayLocalByDefault(t *testing.T) {
	answer := sse(`{"choices":[{"delta":{"content":"ok"},"finish_reason":"stop"}]}`)
	for _, c := range []struct {
		model, share string
		want         bool
	}{{"qwen", "", true}, {"qwen", "false", false}, {"big-cloud", "", false}, {"big-cloud", "true", true}} {
		s := serve(t, answer)
		if _, err := ask(t, Config{Provider: "ollama", OllamaURL: s.URL, Model: c.model, ShareMessages: c.share}, "?"); err != nil {
			t.Fatal(err)
		}
		if got := slices.Contains(toolNames(s.bodies[0]), "read_messages"); got != c.want {
			t.Errorf("%s share=%q: can read messages = %v", c.model, c.share, got)
		}
	}
}

func TestLocal(t *testing.T) {
	for base, want := range map[string]bool{
		"http://localhost:11434/v1": true, "http://host.docker.internal:1": true, "http://[::1]:1": true, "http://192.168.1.4:8000": true,
		"http://vllm:8000": true, "https://api.openai.com/v1": false, "http://8.8.8.8": false,
	} {
		if got := (&Service{cfg: Config{BaseURL: base}}).local("m"); got != want {
			t.Errorf("local(%s) = %v", base, got)
		}
	}
}

func TestLongResultsAreCut(t *testing.T) {
	r, l := run(t.Context(), testTools(), call{id: "x", name: "read_messages", args: json.RawMessage(`{"topic":"t"}`)})
	if len(r.text) > maxResult+40 || !strings.HasSuffix(r.text, "too long)") || l.Error != nil {
		t.Errorf("len = %d, lookup = %+v", len(r.text), l)
	}
	if r, _ := run(t.Context(), testTools(), call{name: "get_topic", args: json.RawMessage(`{"topic":`)}); !r.failed {
		t.Error("broken arguments were accepted")
	}
}

func TestStatus(t *testing.T) {
	s := serve(t)
	for _, c := range []struct {
		name  string
		cfg   Config
		state api.AssistantStatusState
		want  string
	}{
		{"off", Config{Provider: "off"}, api.Off, "turned off"},
		{"ollama stopped", Config{Provider: "ollama", OllamaURL: "http://127.0.0.1:1"}, api.Unavailable, "isn't answering"},
		{"model missing", Config{Provider: "ollama", OllamaURL: s.URL, Model: "llama"}, api.Unavailable, "ollama pull llama"},
		{"no key", Config{Provider: "anthropic"}, api.Unavailable, "STREAMOPS_LLM_API_KEY"},
		{"ready", Config{Provider: "ollama", OllamaURL: s.URL}, api.Ready, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			svc, err := New(c.cfg, nil)
			if err != nil {
				t.Fatal(err)
			}
			st := svc.Status(t.Context())
			if st.State != c.state || (c.want != "" && (st.Detail == nil || !strings.Contains(*st.Detail, c.want))) {
				t.Errorf("status = %+v", st)
			}
			if c.state == api.Ready && (len(st.Models) != 2 || st.Models[0] != api.AssistantModel{Name: "qwen", Local: true, SharesMessages: true} || st.Models[1].Local) {
				t.Errorf("models = %v", st.Models)
			}
		})
	}
	if _, err := New(Config{Provider: "gemini"}, nil); err == nil {
		t.Error("unknown provider was accepted")
	}
}

func anthropicSSE(events ...string) string {
	var b strings.Builder
	for _, e := range events {
		var v struct{ Type string }
		_ = json.Unmarshal([]byte(e), &v)
		fmt.Fprintf(&b, "event: %s\ndata: %s\n\n", v.Type, e)
	}
	return b.String()
}

const messageStart = `{"type":"message_start","message":{"id":"m","type":"message","role":"assistant","model":"claude-opus-5-6","content":[],"stop_reason":null,"usage":{"input_tokens":1,"output_tokens":1}}}`

func TestAnthropic(t *testing.T) {
	s := serve(t,
		anthropicSSE(messageStart,
			`{"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":"","signature":""}}`,
			`{"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig"}}`,
			`{"type":"content_block_stop","index":0}`,
			`{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","id":"a","name":"get_topic","input":{}}}`,
			`{"type":"content_block_delta","index":1,"delta":{"type":"input_json_delta","partial_json":"{\"topic\":\"orders\"}"}}`,
			`{"type":"content_block_stop","index":1}`,
			`{"type":"message_delta","delta":{"stop_reason":"tool_use"},"usage":{"output_tokens":5}}`, `{"type":"message_stop"}`),
		anthropicSSE(messageStart,
			`{"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}`,
			`{"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"42 messages."}}`,
			`{"type":"content_block_stop","index":0}`,
			`{"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}`, `{"type":"message_stop"}`))
	cfg := Config{Provider: "anthropic", BaseURL: s.URL, APIKey: "k", ShareMessages: "false"}
	got, err := ask(t, cfg, "How many?")
	if err != nil || got.text != "42 messages." || len(got.lookups) != 1 {
		t.Fatalf("got %+v, %v", got, err)
	}
	if s.headers[0].Get("Authorization") != "Bearer k" || !strings.Contains(strings.Join(s.headers[0].Values("Anthropic-Beta"), ","), "server-side-fallback") || s.bodies[0]["fallbacks"] != "default" {
		t.Errorf("headers = %v, fallbacks = %v", s.headers[0], s.bodies[0]["fallbacks"])
	}
	if slices.Contains(toolNames(s.bodies[0]), "read_messages") {
		t.Error("messages were offered to a hosted model")
	}
	msgs := s.bodies[1]["messages"].([]any)
	if len(msgs) != 5 || msgs[1].(map[string]any)["role"] != "assistant" {
		t.Fatalf("messages = %v", msgs)
	}
	// The API rejects a tool result if the thinking before it was changed.
	thought := msgs[3].(map[string]any)["content"].([]any)[0].(map[string]any)
	res := msgs[4].(map[string]any)["content"].([]any)[0].(map[string]any)
	if thought["signature"] != "sig" || res["tool_use_id"] != "a" {
		t.Errorf("thinking = %v, result = %v", thought, res)
	}
	refusal := serve(t, anthropicSSE(messageStart, `{"type":"message_delta","delta":{"stop_reason":"refusal"},"usage":{"output_tokens":0}}`, `{"type":"message_stop"}`))
	cfg.BaseURL = refusal.URL
	if _, err := ask(t, cfg, "?"); err == nil || !strings.Contains(apperr.From(err).Detail, "declined") {
		t.Errorf("refusal: %v", err)
	}
	denied := serve(t, `401!{"type":"error","error":{"type":"authentication_error","message":"invalid x-api-key"}}`)
	cfg.BaseURL = denied.URL
	if _, err := ask(t, cfg, "?"); err == nil || !strings.Contains(apperr.From(err).Detail, "STREAMOPS_LLM_API_KEY") {
		t.Errorf("bad key: %v", err)
	}
}
