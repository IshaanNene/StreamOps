package assistant

import (
	"context"
	"encoding/json"
	"errors"
	"strings"

	"github.com/anthropics/anthropic-sdk-go/v2"
	"github.com/anthropics/anthropic-sdk-go/v2/option"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
)

// claude uses Anthropic's own SDK. Its OpenAI-compatible endpoint is meant for
// trying models out, not for production.
type claude struct {
	client anthropic.Client
	cfg    Config
}

func newAnthropic(cfg Config) *claude {
	return &claude{cfg: cfg, client: anthropic.NewClient(option.WithAPIKey(cfg.APIKey), option.WithBaseURL(cfg.BaseURL))}
}

func (p *claude) models(context.Context) ([]string, error) {
	if p.cfg.APIKey == "" {
		return nil, failed("Set STREAMOPS_LLM_API_KEY to your Anthropic API key.")
	}
	return []string{p.cfg.Model}, nil
}

type claudeConversation struct {
	p      *claude
	params anthropic.BetaMessageNewParams
}

func (p *claude) start(model, system string, tools []Tool, history []api.ChatMessage) conversation {
	c := &claudeConversation{p: p, params: anthropic.BetaMessageNewParams{
		Model: model, MaxTokens: 16000,
		System:       []anthropic.BetaTextBlockParam{{Text: system}},
		CacheControl: anthropic.NewBetaCacheControlEphemeralParam(),
	}}
	if currentGeneration(model) {
		c.params.OutputConfig = anthropic.BetaOutputConfigParam{Effort: anthropic.BetaOutputConfigEffortMedium}
		// If a safety filter declines, another Claude model answers instead.
		c.params.Betas = []anthropic.AnthropicBeta{anthropic.AnthropicBetaServerSideFallback2026_07_01}
		c.params.Fallbacks = anthropic.BetaFallbacksParamOfDefault()
	}
	for _, t := range tools {
		properties, required := t.schema()
		c.params.Tools = append(c.params.Tools, anthropic.BetaToolUnionParam{OfTool: &anthropic.BetaToolParam{
			Name: t.Name, Description: anthropic.String(t.Description),
			InputSchema: anthropic.BetaToolInputSchemaParam{Properties: properties, Required: required},
		}})
	}
	for _, m := range history {
		text := anthropic.NewBetaTextBlock(m.Text)
		if m.Role == api.Assistant {
			c.params.Messages = append(c.params.Messages, anthropic.BetaMessageParam{
				OfAssistant: &anthropic.BetaAssistantMessageParam{Content: []anthropic.BetaContentBlockParamUnion{text}}})
		} else {
			c.params.Messages = append(c.params.Messages, anthropic.NewBetaUserMessage(text))
		}
	}
	return c
}

// currentGeneration lists the models known to accept effort and fallbacks.
func currentGeneration(model string) bool {
	for _, prefix := range []string{"claude-opus-5", "claude-sonnet-5-5", "claude-sonnet-5-6", "claude-fable-5"} {
		if strings.HasPrefix(model, prefix) {
			return true
		}
	}
	return false
}

func (c *claudeConversation) next(ctx context.Context, emit func(string) error) ([]call, error) {
	stream := c.p.client.Beta.Messages.NewStreaming(ctx, c.params)
	defer stream.Close()
	var m anthropic.BetaMessage
	for stream.Next() {
		event := stream.Current()
		if err := m.Accumulate(event); err != nil {
			return nil, failed("The model server sent a reply that can't be read.")
		}
		if d, ok := event.AsAny().(anthropic.BetaRawContentBlockDeltaEvent); ok {
			if t, ok := d.Delta.AsAny().(anthropic.BetaTextDelta); ok {
				if err := emit(t.Text); err != nil {
					return nil, err
				}
			}
		}
	}
	if err := stream.Err(); err != nil {
		var e *anthropic.Error
		if errors.As(err, &e) {
			return nil, refused(e.StatusCode, reason([]byte(e.RawJSON())))
		}
		return nil, unreachable(err)
	}
	switch m.StopReason {
	case anthropic.BetaStopReasonEndTurn, anthropic.BetaStopReasonStopSequence:
		return nil, nil
	case anthropic.BetaStopReasonToolUse:
	case anthropic.BetaStopReasonRefusal:
		return nil, failed("The model declined to answer.")
	case anthropic.BetaStopReasonMaxTokens, anthropic.BetaStopReasonModelContextWindowExceeded:
		return nil, failed("The answer was cut off because it reached the model's length limit.")
	default:
		return nil, failed("The model stopped before finishing. Try again.")
	}
	c.params.Messages = append(c.params.Messages, m.ToParam())
	var calls []call
	for _, b := range m.Content {
		if t, ok := b.AsAny().(anthropic.BetaToolUseBlock); ok {
			calls = append(calls, call{id: t.ID, name: t.Name, args: json.RawMessage(t.JSON.Input.Raw())})
		}
	}
	return calls, nil
}

func (c *claudeConversation) add(results []result) {
	blocks := make([]anthropic.BetaContentBlockParamUnion, len(results))
	for i, r := range results {
		blocks[i] = anthropic.NewBetaToolResultBlock(r.id, r.text, r.failed)
	}
	c.params.Messages = append(c.params.Messages, anthropic.NewBetaUserMessage(blocks...))
}
