// Package kafka reads and administers the cluster. It never joins a consumer
// group, so looking at a topic cannot disturb the applications using it. It
// writes only to the replay topics that StreamOps creates.
package kafka

import (
	"cmp"
	"context"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
)

const service = "kafka"

type Client struct {
	brokers  []string
	security []kgo.Opt
	kgo      *kgo.Client
	admin    *kadm.Client
}

// New does not connect, so the control plane can start before Kafka.
func New(brokers []string, security ...kgo.Opt) (*Client, error) {
	c := &Client{brokers: brokers, security: security}
	var err error
	if c.kgo, err = kgo.NewClient(c.options()...); err != nil {
		return nil, err
	}
	c.admin = kadm.NewClient(c.kgo)
	return c, nil
}

// options fail fast: a page should say Kafka is down, not hang.
func (c *Client) options() []kgo.Opt {
	return append([]kgo.Opt{
		kgo.SeedBrokers(c.brokers...),
		kgo.ClientID("streamops-control-plane"),
		kgo.DialTimeout(2 * time.Second),
		kgo.RequestRetries(2),
		kgo.RetryTimeout(4 * time.Second),
		kgo.ProducerBatchMaxBytes(10 << 20),
		kgo.FetchMaxBytes(16 << 20), // the default would not fit in the container's memory
	}, c.security...)
}

func (c *Client) Close() { c.kgo.Close() }

// Ping returns the broker version.
func (c *Client) Ping(ctx context.Context) (string, error) {
	vs, err := c.admin.ApiVersions(ctx)
	if err != nil {
		return "", classify(err)
	}
	for _, v := range vs {
		if v.Err == nil {
			return v.VersionGuess(), nil
		}
		err = v.Err
	}
	if err == nil {
		err = errors.New("no brokers in the cluster metadata")
	}
	return "", classify(err)
}

// Sample is one reading of the whole cluster.
type Sample struct {
	At     time.Time
	Topics []api.Topic
	// Ends is the sum of end offsets for each topic. It only grows, which
	// makes it the right input for throughput; retention lowers Messages.
	Ends     map[string]int64
	Groups   int
	TotalLag int64
}

func (c *Client) Sample(ctx context.Context) (Sample, error) {
	topics, ends, err := c.topics(ctx)
	if err != nil {
		return Sample{}, err
	}
	s := Sample{At: time.Now(), Topics: topics, Ends: ends}
	lags, err := c.admin.Lag(ctx)
	if err != nil {
		return Sample{}, classify(err)
	}
	s.Groups = len(lags)
	for _, l := range lags {
		if l.Error() == nil {
			s.TotalLag += l.Lag.Total()
		}
	}
	return s, nil
}

func (c *Client) Topics(ctx context.Context) ([]api.Topic, error) {
	t, _, err := c.topics(ctx)
	return t, err
}

func (c *Client) topics(ctx context.Context) ([]api.Topic, map[string]int64, error) {
	details, err := c.admin.ListTopicsWithInternal(ctx)
	if err != nil {
		return nil, nil, classify(err)
	}
	names := details.Names()
	if len(names) == 0 {
		return []api.Topic{}, map[string]int64{}, nil
	}
	starts, ends, err := c.bounds(ctx, names...)
	if err != nil {
		return nil, nil, err
	}
	out := make([]api.Topic, 0, len(details))
	sums := make(map[string]int64, len(details))
	for _, d := range details.Sorted() {
		t, sum := summarise(d, starts, ends)
		out = append(out, t)
		sums[d.Topic] = sum
	}
	return out, sums, nil
}

func summarise(d kadm.TopicDetail, starts, ends kadm.ListedOffsets) (api.Topic, int64) {
	t := api.Topic{Name: d.Topic, Internal: d.IsInternal, Partitions: len(d.Partitions)}
	var sum int64
	for _, p := range d.Partitions {
		t.ReplicationFactor = max(t.ReplicationFactor, len(p.Replicas))
		if len(p.ISR) < len(p.Replicas) {
			t.UnderReplicated++
		}
		start, ok1 := starts.Lookup(d.Topic, p.Partition)
		end, ok2 := ends.Lookup(d.Topic, p.Partition)
		if ok1 && ok2 && start.Err == nil && end.Err == nil {
			t.Messages += end.Offset - start.Offset
			sum += end.Offset
		}
	}
	return t, sum
}

func (c *Client) bounds(ctx context.Context, topics ...string) (starts, ends kadm.ListedOffsets, err error) {
	if starts, err = c.admin.ListStartOffsets(ctx, topics...); err != nil {
		return nil, nil, classify(err)
	}
	if ends, err = c.admin.ListEndOffsets(ctx, topics...); err != nil {
		return nil, nil, classify(err)
	}
	return starts, ends, nil
}

func (c *Client) describe(ctx context.Context, topic string) (kadm.TopicDetail, error) {
	details, err := c.admin.ListTopicsWithInternal(ctx, topic)
	if err != nil {
		return kadm.TopicDetail{}, classify(err)
	}
	d, ok := details[topic]
	if !ok || errors.Is(d.Err, kerr.UnknownTopicOrPartition) || errors.Is(d.Err, kerr.InvalidTopicException) {
		return d, apperr.NotFound("Topic")
	}
	return d, classify(d.Err)
}

func (c *Client) Topic(ctx context.Context, name string) (api.TopicDetail, error) {
	d, err := c.describe(ctx, name)
	if err != nil {
		return api.TopicDetail{}, err
	}
	starts, ends, err := c.bounds(ctx, name)
	if err != nil {
		return api.TopicDetail{}, err
	}
	out := api.TopicDetail{Partitions: []api.Partition{}, Config: []api.TopicConfig{}}
	out.Topic, _ = summarise(d, starts, ends)
	for _, p := range d.Partitions.Sorted() {
		start, _ := starts.Lookup(name, p.Partition)
		end, _ := ends.Lookup(name, p.Partition)
		out.Partitions = append(out.Partitions, api.Partition{
			Partition: p.Partition, Leader: p.Leader, Replicas: nonNil(p.Replicas), Isr: nonNil(p.ISR),
			StartOffset: max(start.Offset, 0), EndOffset: max(end.Offset, 0),
		})
	}
	configs, err := c.admin.DescribeTopicConfigs(ctx, name)
	if err != nil {
		return out, classify(err)
	}
	rc, err := configs.On(name, nil)
	if err != nil {
		return out, classify(err)
	}
	for _, cfg := range rc.Configs {
		if cfg.Source == kmsg.ConfigSourceDynamicTopicConfig {
			out.Config = append(out.Config, api.TopicConfig{Key: cfg.Key, Value: cfg.MaybeValue()})
		}
	}
	slices.SortFunc(out.Config, func(a, b api.TopicConfig) int { return cmp.Compare(a.Key, b.Key) })
	return out, nil
}

// CreateTopic reports whether the topic was created; false means it existed.
func (c *Client) CreateTopic(ctx context.Context, name string, partitions int32, retentionMs *int64) (bool, error) {
	configs := map[string]*string{}
	if retentionMs != nil {
		configs["retention.ms"] = kadm.StringPtr(strconv.FormatInt(*retentionMs, 10))
	}
	return c.createTopic(ctx, name, partitions, configs)
}

// CreatePipelineTopic makes sure a pipeline's topic for failed or replayed events
// exists. It takes larger messages than other topics, because these events get
// extra headers. One partition keeps replayed events in order.
func (c *Client) CreatePipelineTopic(ctx context.Context, name string) error {
	_, err := c.createTopic(ctx, name, 1, map[string]*string{"max.message.bytes": kadm.StringPtr("10485760")})
	return err
}

// StartAtEnd makes a consumer group begin at the end of a topic, unless it has
// already read some of it. Recording this in Kafka before the first start means
// a crash before the first checkpoint skips nothing.
func (c *Client) StartAtEnd(ctx context.Context, group, topic string) error {
	committed, err := c.admin.FetchOffsets(ctx, group)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return classify(err)
	}
	if len(committed[topic]) > 0 {
		return nil
	}
	ends, err := c.admin.ListEndOffsets(ctx, topic)
	if err == nil {
		err = ends.Error()
	}
	if err != nil {
		return classify(err)
	}
	return classify(c.admin.CommitAllOffsets(ctx, group, ends.Offsets()))
}

func (c *Client) createTopic(ctx context.Context, name string, partitions int32, configs map[string]*string) (bool, error) {
	// -1 uses the broker's default replication factor.
	resp, err := c.admin.CreateTopic(ctx, partitions, -1, configs, name)
	if err == nil {
		err = resp.Err
	}
	switch {
	case errors.Is(err, kerr.TopicAlreadyExists):
		return false, nil
	case errors.Is(err, kerr.InvalidTopicException), errors.Is(err, kerr.InvalidConfig), errors.Is(err, kerr.InvalidPartitions):
		detail := resp.ErrMessage
		if detail == "" {
			detail = err.Error()
		}
		return false, apperr.Invalid("name", detail)
	case err != nil:
		return false, classify(err)
	}
	c.awaitTopic(ctx, name)
	return true, nil
}

// awaitTopic waits until a new topic can be read. Kafka confirms a topic before
// its brokers have all heard of it, and the client then remembers a "not found"
// for five seconds. Asking for fresh metadata here also corrects that memory.
// The topic exists either way, so running out of time is not an error.
func (c *Client) awaitTopic(ctx context.Context, name string) {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	topic := kmsg.NewMetadataRequestTopic()
	topic.Topic = &name
	req := kmsg.NewPtrMetadataRequest()
	req.Topics = append(req.Topics, topic)
	for {
		resp, err := c.kgo.RequestCachedMetadata(ctx, req, time.Millisecond)
		if err == nil && len(resp.Topics) == 1 && readable(resp.Topics[0]) {
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
}

func readable(t kmsg.MetadataResponseTopic) bool {
	return t.ErrorCode == 0 && len(t.Partitions) > 0 &&
		!slices.ContainsFunc(t.Partitions, func(p kmsg.MetadataResponseTopicPartition) bool { return p.ErrorCode != 0 || p.Leader < 0 })
}

func (c *Client) Groups(ctx context.Context) ([]api.Group, error) {
	types, err := c.groupTypes(ctx)
	if err != nil {
		return nil, err
	}
	lags, err := c.admin.Lag(ctx)
	if err != nil {
		return nil, classify(err)
	}
	out := make([]api.Group, 0, len(lags))
	for _, l := range lags.Sorted() {
		out = append(out, groupOf(l, types[l.Group]))
	}
	return out, nil
}

func (c *Client) Group(ctx context.Context, name string) (api.GroupDetail, error) {
	types, err := c.groupTypes(ctx)
	if err != nil {
		return api.GroupDetail{}, err
	}
	kind, ok := types[name]
	if !ok { // describing an unknown group returns a "Dead" one, not an error
		return api.GroupDetail{}, apperr.NotFound("Consumer group")
	}
	lags, err := c.admin.Lag(ctx, name)
	if err != nil {
		return api.GroupDetail{}, classify(err)
	}
	l, ok := lags[name]
	if !ok {
		return api.GroupDetail{}, apperr.NotFound("Consumer group")
	}
	out := api.GroupDetail{Group: groupOf(l, kind), Partitions: []api.GroupPartition{}}
	for _, p := range l.Lag.Sorted() {
		gp := api.GroupPartition{Topic: p.Topic, Partition: p.Partition}
		if p.Commit.At >= 0 {
			gp.CommittedOffset = &p.Commit.At
		}
		if p.End.Err == nil {
			gp.EndOffset = &p.End.Offset
		}
		if p.Err != nil {
			gp.Error = ptr(p.Err.Error())
		} else {
			gp.Lag = &p.Lag
		}
		if m := p.Member; m != nil {
			gp.MemberId, gp.ClientId, gp.Host = &m.MemberID, &m.ClientID, &m.ClientHost
		}
		out.Partitions = append(out.Partitions, gp)
	}
	return out, nil
}

func (c *Client) groupTypes(ctx context.Context) (map[string]string, error) {
	listed, err := c.admin.ListGroups(ctx)
	if err != nil {
		return nil, classify(err)
	}
	out := make(map[string]string, len(listed))
	for _, g := range listed {
		out[g.Group] = g.GroupType
	}
	return out, nil
}

func groupOf(l kadm.DescribedGroupLag, kind string) api.Group {
	g := api.Group{Name: l.Group, State: l.State, Type: kind, Members: len(l.Members), Topics: []string{}}
	for t := range l.Lag {
		g.Topics = append(g.Topics, t)
	}
	slices.Sort(g.Topics)
	if err := l.Error(); err != nil {
		g.Error = ptr(err.Error())
	} else {
		g.Lag = ptr(l.Lag.Total())
	}
	return g
}

// classify treats anything that is not a broker's answer as "unreachable".
func classify(err error) error {
	if err == nil {
		return nil
	}
	var known *apperr.Error
	if errors.As(err, &known) {
		return err
	}
	if errors.Is(err, kerr.SaslAuthenticationFailed) || errors.Is(err, kerr.UnsupportedSaslMechanism) {
		e := apperr.Unavailable(service, err)
		e.Detail = "Kafka rejected the login. Check STREAMOPS_KAFKA_USERNAME, STREAMOPS_KAFKA_PASSWORD and STREAMOPS_KAFKA_SASL_MECHANISM."
		return e
	}
	var ke *kerr.Error
	if errors.As(err, &ke) && !ke.Retriable {
		return err
	}
	return apperr.Unavailable(service, err)
}

func ptr[T any](v T) *T { return &v }

func nonNil(v []int32) []int32 {
	if v == nil {
		return []int32{}
	}
	return v
}
