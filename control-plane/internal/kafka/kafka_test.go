package kafka

import (
	"context"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// fake starts an in-process Kafka, so these tests run on any machine.
func fake(t *testing.T, opts ...kfake.Opt) (*Client, *kfake.Cluster) {
	t.Helper()
	cluster, err := kfake.NewCluster(append([]kfake.Opt{kfake.NumBrokers(1)}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(cluster.Close)
	c, err := New(cluster.ListenAddrs())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c, cluster
}

// hide makes the cluster deny knowing a topic for the next n metadata requests.
func hide(cluster *kfake.Cluster, topic string, n int) {
	cluster.ControlKey(int16(kmsg.Metadata), func(req kmsg.Request) (kmsg.Response, error, bool) {
		if n == 0 {
			cluster.DropControl()
			return nil, nil, false
		}
		cluster.KeepControl()
		asked := req.(*kmsg.MetadataRequest)
		if len(asked.Topics) != 1 || asked.Topics[0].Topic == nil || *asked.Topics[0].Topic != topic {
			return nil, nil, false
		}
		n--
		resp := asked.ResponseKind().(*kmsg.MetadataResponse)
		missing := kmsg.NewMetadataResponseTopic()
		missing.Topic, missing.ErrorCode = &topic, kerr.UnknownTopicOrPartition.Code
		resp.Topics = append(resp.Topics, missing)
		return resp, nil, true
	})
}

// Kafka confirms a new topic before every broker has heard of it.
func TestNewTopicCanBeOpenedAtOnce(t *testing.T) {
	c, cluster := fake(t)
	hide(cluster, "orders", 3)
	created, err := c.CreateTopic(t.Context(), "orders", 2, nil)
	if err != nil || !created {
		t.Fatalf("created=%v err=%v", created, err)
	}
	d, err := c.Topic(t.Context(), "orders")
	if err != nil || len(d.Partitions) != 2 {
		t.Errorf("topic = %+v, err = %v", d, err)
	}
}

func TestCreatingATopicDoesNotWaitForever(t *testing.T) {
	c, cluster := fake(t)
	hide(cluster, "orders", 10_000)
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	if created, err := c.CreateTopic(ctx, "orders", 1, nil); err != nil || !created {
		t.Errorf("created=%v err=%v, want success: the topic exists", created, err)
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Errorf("took %s", d)
	}
}
