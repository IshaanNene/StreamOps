package assistant

import (
	"bufio"
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
)

// openAI speaks the chat completions format, which Ollama and most other
// model servers also accept.
type openAI struct {
	base, key string
	http      *http.Client
}

func (p *openAI) do(ctx context.Context, method, path string, body any) (*http.Response, error) {
	var r io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		r = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, p.base+path, r)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if p.key != "" {
		req.Header.Set("Authorization", "Bearer "+p.key)
	}
	res, err := p.http.Do(req)
	if err != nil {
		return nil, unreachable(err)
	}
	if res.StatusCode/100 != 2 {
		defer res.Body.Close()
		b, _ := io.ReadAll(io.LimitReader(res.Body, 4096))
		return nil, refused(res.StatusCode, reason(b))
	}
	return res, nil
}

func unreachable(err error) error {
	e := apperr.Unavailable(service, err)
	e.Title, e.Detail = "The model server can't be reached", "Check STREAMOPS_LLM_BASE_URL and that the server is running."
	return e
}

// refused explains an HTTP error from any provider.
func refused(status int, why string) error {
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return failed("The model server rejected the API key. Check STREAMOPS_LLM_API_KEY.")
	case status == http.StatusTooManyRequests:
		return failed("The model server is limiting requests. Wait a moment and try again.")
	case strings.Contains(why, "does not support tools"):
		return failed("This model can't look things up, because it doesn't support tools. Choose one that does.")
	}
	return failed(strings.TrimSpace(fmt.Sprintf("The model server returned status %d. %s", status, why)))
}

// reason finds the message in the error shapes that servers use.
func reason(b []byte) string {
	var e struct {
		Error json.RawMessage `json:"error"`
	}
	var nested struct {
		Message string `json:"message"`
	}
	text := ""
	if json.Unmarshal(b, &e) == nil && json.Unmarshal(e.Error, &text) != nil && json.Unmarshal(e.Error, &nested) == nil {
		text = nested.Message
	}
	return text[:min(len(text), 300)]
}

func (p *openAI) models(ctx context.Context) ([]string, error) {
	res, err := p.do(ctx, http.MethodGet, "/models", nil)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	var list struct {
		Data []struct {
			ID string `json:"id"`
		} `json:"data"`
	}
	if err := json.NewDecoder(io.LimitReader(res.Body, 4<<20)).Decode(&list); err != nil {
		return nil, failed("The model server returned a list of models that can't be read.")
	}
	out := []string{}
	for _, m := range list.Data {
		out = append(out, m.ID)
	}
	return out, nil
}

type oaMessage struct {
	Role       string   `json:"role"`
	Content    string   `json:"content"`
	ToolCalls  []oaCall `json:"tool_calls,omitempty"`
	ToolCallID string   `json:"tool_call_id,omitempty"`
}

type oaCall struct {
	Index    *int   `json:"index,omitempty"`
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

type oaConversation struct {
	p        *openAI
	model    string
	tools    []map[string]any
	messages []oaMessage
}

func (p *openAI) start(model, system string, tools []Tool, history []api.ChatMessage) conversation {
	c := &oaConversation{p: p, model: model, messages: []oaMessage{{Role: "system", Content: system}}}
	for _, t := range tools {
		properties, required := t.schema()
		c.tools = append(c.tools, map[string]any{"type": "function", "function": map[string]any{
			"name": t.Name, "description": t.Description,
			"parameters": map[string]any{"type": "object", "properties": properties, "required": required},
		}})
	}
	for _, m := range history {
		c.messages = append(c.messages, oaMessage{Role: string(m.Role), Content: m.Text})
	}
	return c
}

func (c *oaConversation) next(ctx context.Context, emit func(string) error) ([]call, error) {
	res, err := c.p.do(ctx, http.MethodPost, "/chat/completions", map[string]any{
		"model": c.model, "messages": c.messages, "tools": c.tools, "stream": true})
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()

	reply := oaMessage{Role: "assistant"}
	finish := ""
	lines := bufio.NewScanner(res.Body)
	lines.Buffer(nil, 1<<20)
	done := false
	for !done && lines.Scan() {
		data, ok := strings.CutPrefix(lines.Text(), "data:")
		if !ok {
			continue
		}
		if data = strings.TrimSpace(data); data == "[DONE]" {
			done = true
			continue
		}
		var chunk struct {
			Error   json.RawMessage `json:"error"`
			Choices []struct {
				Delta        oaMessage `json:"delta"`
				FinishReason string    `json:"finish_reason"`
			} `json:"choices"`
		}
		if err := json.Unmarshal([]byte(data), &chunk); err != nil {
			return nil, failed("The model server sent a reply that can't be read.")
		}
		if len(chunk.Error) > 0 && string(chunk.Error) != "null" {
			return nil, failed(reason([]byte(data)))
		}
		if len(chunk.Choices) == 0 {
			continue
		}
		choice := chunk.Choices[0]
		finish = cmp.Or(choice.FinishReason, finish)
		reply.Content += choice.Delta.Content
		if err := emit(choice.Delta.Content); err != nil {
			return nil, err
		}
		for _, d := range choice.Delta.ToolCalls {
			reply.ToolCalls = merge(reply.ToolCalls, d)
		}
	}
	if err := lines.Err(); err != nil {
		return nil, unreachable(err)
	}
	if !done && finish == "" {
		return nil, failed("The connection to the model server closed before the answer was complete.")
	}
	switch finish {
	case "length":
		return nil, failed("The answer was cut off because it reached the model's length limit.")
	case "content_filter":
		return nil, failed("The model declined to answer.")
	}
	c.messages = append(c.messages, reply)
	calls := make([]call, len(reply.ToolCalls))
	for i, t := range reply.ToolCalls {
		calls[i] = call{id: t.ID, name: t.Function.Name, args: json.RawMessage(t.Function.Arguments)}
	}
	return calls, nil
}

// merge adds a streamed piece to the call it belongs to. OpenAI splits one
// call over many pieces with the same index. Ollama sends each call whole, and
// older versions give them all index 0, so a new ID always starts a new call.
func merge(calls []oaCall, d oaCall) []oaCall {
	i := len(calls) - 1
	if d.ID != "" {
		i = slices.IndexFunc(calls, func(c oaCall) bool { return c.ID == d.ID })
	} else if d.Index != nil {
		if j := slices.IndexFunc(calls, func(c oaCall) bool { return c.Index != nil && *c.Index == *d.Index }); j >= 0 {
			i = j
		}
	}
	if i < 0 {
		d.Type = "function"
		if d.ID == "" {
			d.ID = fmt.Sprintf("call_%d", len(calls))
		}
		return append(calls, d)
	}
	calls[i].Function.Name = cmp.Or(calls[i].Function.Name, d.Function.Name)
	calls[i].Function.Arguments += d.Function.Arguments
	return calls
}

func (c *oaConversation) add(results []result) {
	for _, r := range results {
		text := r.text
		if r.failed {
			text = "Error: " + text
		}
		c.messages = append(c.messages, oaMessage{Role: "tool", Content: text, ToolCallID: r.id})
	}
}
