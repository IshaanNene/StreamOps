package assistant

import (
	"context"
	"errors"
	"fmt"
	"net/url"

	"github.com/google/uuid"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/kafka"
)

// Tool is one read-only lookup.
type Tool struct {
	Name, Title, Description string
	// Params are the arguments it accepts, all from the shared set in Args.
	Params, Required []string
	ReadsMessages    bool
	describe         func(Args) (label, href string)
	run              func(context.Context, Args) (any, error)
}

// Args holds every argument any tool accepts.
type Args struct {
	Topic     string `json:"topic"`
	Group     string `json:"group"`
	Pipeline  string `json:"pipeline"`
	Partition *int32 `json:"partition"`
	Offset    *int64 `json:"offset"`
	Contains  string `json:"contains"`
	Limit     int    `json:"limit"`
}

var params = map[string]map[string]any{
	"topic":     {"type": "string", "description": "Topic name"},
	"group":     {"type": "string", "description": "Consumer group name"},
	"pipeline":  {"type": "string", "description": "A pipeline's slug, from list_pipelines"},
	"partition": {"type": "integer", "description": "Only this partition"},
	"offset":    {"type": "integer", "description": "Read forwards from this offset. Needs partition. Without it, the newest messages come first"},
	"contains":  {"type": "string", "description": "Only messages whose key, headers or value contain this exact text"},
	"limit":     {"type": "integer", "description": "How many messages, from 1 to 20. Default 5"},
}

// schema returns the tool's arguments as JSON Schema.
func (t Tool) schema() (properties map[string]any, required []string) {
	properties = map[string]any{}
	for _, p := range t.Params {
		properties[p] = params[p]
	}
	return properties, append([]string{}, t.Required...)
}

func (a *Args) check(t Tool) error {
	for _, r := range t.Required {
		if (r == "topic" && a.Topic == "") || (r == "group" && a.Group == "") || (r == "pipeline" && a.Pipeline == "") {
			return errors.New(r + " is required.")
		}
	}
	if a.Offset != nil && a.Partition == nil {
		return errors.New("offset needs a partition.")
	}
	if (a.Offset != nil && *a.Offset < 0) || (a.Partition != nil && *a.Partition < 0) || len(a.Contains) > 200 {
		return errors.New("offset and partition cannot be negative, and contains is limited to 200 bytes.")
	}
	if a.Limit <= 0 {
		a.Limit = 5
	}
	a.Limit = min(a.Limit, 20)
	return nil
}

func Tools(overview func() api.Overview, k *kafka.Client, runs func(context.Context) ([]api.GeneratorRun, error),
	pipelines func(context.Context) ([]api.Pipeline, error),
	failures func(context.Context, uuid.UUID, api.FailureFilter) ([]api.FailureGroup, error)) []Tool {
	fixed := func(label, href string) func(Args) (string, string) {
		return func(Args) (string, string) { return label, href }
	}
	return []Tool{
		{Name: "get_overview", Title: "Overview", Description: "Health of each service, Kafka totals, recent events per second, and the latest generator runs. Start here for any question about whether something is wrong.",
			describe: fixed("Checked service health and throughput", "/"),
			run: func(context.Context, Args) (any, error) {
				o := overview()
				o.Throughput = o.Throughput[max(0, len(o.Throughput)-30):]
				return o, nil
			}},
		{Name: "list_topics", Title: "Topics", Description: "Every topic with its partitions, replication and number of retained messages.",
			describe: fixed("Listed topics", "/kafka"),
			run: func(ctx context.Context, _ Args) (any, error) {
				all, err := k.Topics(ctx)
				out := []api.Topic{}
				for _, t := range all {
					if !t.Internal {
						out = append(out, t)
					}
				}
				return out, err
			}},
		{Name: "get_topic", Title: "Topic", Description: "One topic's partitions, offsets, leaders and non-default settings.", Params: []string{"topic"}, Required: []string{"topic"},
			describe: func(a Args) (string, string) {
				return "Looked at topic " + a.Topic, "/kafka/topics/" + url.PathEscape(a.Topic) + "?tab=partitions"
			},
			run: func(ctx context.Context, a Args) (any, error) { return k.Topic(ctx, a.Topic) }},
		{Name: "list_consumer_groups", Title: "Consumer groups", Description: "Every consumer group with its state, topics and total committed lag.",
			describe: fixed("Listed consumer groups", "/kafka/groups"),
			run:      func(ctx context.Context, _ Args) (any, error) { return k.Groups(ctx) }},
		{Name: "get_consumer_group", Title: "Consumer group", Description: "One consumer group's committed offset, end offset, lag and assigned member for each partition.", Params: []string{"group"}, Required: []string{"group"},
			describe: func(a Args) (string, string) {
				return "Looked at group " + a.Group, "/kafka/groups/" + url.PathEscape(a.Group)
			},
			run: func(ctx context.Context, a Args) (any, error) { return k.Group(ctx, a.Group) }},
		{Name: "list_generator_runs", Title: "Generator runs", Description: "The 20 most recent event generator runs, with their settings, seed, progress, malformed count and any error.",
			describe: fixed("Listed generator runs", "/generator"),
			run:      func(ctx context.Context, _ Args) (any, error) { return runs(ctx) }},
		{Name: "list_pipelines", Title: "Pipelines", Description: "Every pipeline with its desired state, versions, and the current or last deployment: its state, when that began, and the error if it is failing. unknown_since means Flink cannot be reached. A pipeline's consumer group is streamops.<slug> and its failed events are in the topic <slug>.dlq. open_failures counts the ones nobody has dealt with.",
			describe: fixed("Looked at pipelines", "/pipelines"),
			run:      func(ctx context.Context, _ Args) (any, error) { return pipelines(ctx) }},
		{Name: "list_failures", Title: "Failed events", Description: "The events that a pipeline could not process, grouped by cause: the step, the error, how many, when, and the version that failed them last. blocking means that the pipeline is stopped on that event until a fix is deployed. The user can deploy a fix and replay a group on the linked page. You cannot.",
			Params: []string{"pipeline"}, Required: []string{"pipeline"}, ReadsMessages: true, // PostgreSQL quotes values in its errors
			describe: func(a Args) (string, string) { return "Looked at failed events of " + a.Pipeline, "/pipelines" },
			run: func(ctx context.Context, a Args) (any, error) {
				all, err := pipelines(ctx)
				if err != nil {
					return nil, err
				}
				for _, p := range all {
					if p.Slug == a.Pipeline {
						return failures(ctx, p.Id, api.FailureFilterOpen)
					}
				}
				return nil, apperr.NotFound("Pipeline " + a.Pipeline)
			}},
		{Name: "read_messages", Title: "Messages", Description: "Messages from a topic, with key, headers and value. Newest first unless offset is given. `scanned` is how many were examined and `exhausted` is false when the search stopped early, so a count of matches may be partial.",
			Params: []string{"topic", "partition", "offset", "contains", "limit"}, Required: []string{"topic"}, ReadsMessages: true,
			describe: func(a Args) (string, string) {
				q := url.Values{}
				label := "Read messages from " + a.Topic
				if a.Contains != "" {
					label += fmt.Sprintf(" containing %q", a.Contains)
					q.Set("contains", a.Contains)
				}
				if a.Partition != nil {
					q.Set("partition", fmt.Sprint(*a.Partition))
				}
				if a.Offset != nil {
					q.Set("offset", fmt.Sprint(*a.Offset))
				}
				href := "/kafka/topics/" + url.PathEscape(a.Topic)
				if len(q) > 0 {
					href += "?" + q.Encode()
				}
				return label, href
			},
			run: func(ctx context.Context, a Args) (any, error) {
				return k.Messages(ctx, kafka.MessageQuery{Topic: a.Topic, Partition: a.Partition, Offset: a.Offset,
					Contains: a.Contains, Limit: a.Limit, MaxValueBytes: 600})
			}},
	}
}
