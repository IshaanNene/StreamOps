package reconcile

import (
	"context"
	"errors"
	"math"
	"strings"
	"sync"
	"time"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/flink"
	"github.com/IshaanNene/StreamOps/control-plane/internal/kafka"
	"github.com/IshaanNene/StreamOps/control-plane/internal/pipeline"
)

// operator is the name Flink gives a node, and the prefix of its metrics.
type operator struct{ node, name, metric string }

func operators(s pipeline.Spec) []operator {
	var out []operator
	for _, n := range s.Nodes {
		o := operator{n.Id, n.Id, n.Id}
		switch n.Kind {
		case pipeline.Source:
			o.name = "Source: " + n.Id
		case pipeline.KafkaSink:
			o.name = n.Id + ": Writer"
		}
		o.metric = strings.NewReplacer(" ", "_", ":", "_").Replace(o.name)
		out = append(out, o)
	}
	return out
}

func in(vertex string, o operator) bool {
	for part := range strings.SplitSeq(vertex, " -> ") {
		for p := range strings.SplitSeq(strings.Trim(part, "()"), ", ") {
			if strings.Trim(p, "()") == o.name {
				return true
			}
		}
	}
	return false
}

// Job describes a running job by the nodes of its pipeline instead of Flink's tasks.
func Job(ctx context.Context, f *flink.Client, k *kafka.Client, slug string, spec pipeline.Spec, id string) (api.PipelineJob, error) {
	job, err := f.Job(ctx, id)
	if errors.Is(err, flink.ErrNotFound) {
		return api.PipelineJob{}, apperr.NotFound("Job")
	}
	if err != nil {
		return api.PipelineJob{}, err
	}
	out := api.PipelineJob{JobId: id, State: job.State, At: time.Now().UTC(), Nodes: []api.JobNode{}, Exceptions: []api.JobException{}}
	if job.StartTime > 0 {
		at := time.UnixMilli(job.StartTime).UTC()
		out.StartedAt = &at
	}
	ops := operators(spec)
	nodes := make([]api.JobNode, len(ops))
	for i, o := range ops {
		nodes[i] = api.JobNode{NodeId: o.node, Status: "UNKNOWN"}
	}
	var wg sync.WaitGroup
	for _, v := range job.Vertices {
		var names []string
		var mine []int
		for i, o := range ops {
			if in(v.Name, o) {
				mine = append(mine, i)
				nodes[i].Status = v.Status
				for _, m := range []string{"numRecordsIn", "numRecordsOut", "numRecordsInPerSecond", "numRecordsOutPerSecond", "failed", "written", "pendingRecords"} {
					names = append(names, o.metric+"."+m)
				}
			}
		}
		if len(mine) == 0 || !job.Healthy() {
			continue
		}
		wg.Go(func() { // each vertex writes only its own nodes
			got, err := f.Sum(ctx, id, v.ID, names)
			if err != nil {
				return
			}
			level, _ := f.Backpressure(ctx, id, v.ID)
			for _, i := range mine {
				fill(&nodes[i], ops[i], got)
				if ops[i].name != ops[i].node && strings.HasPrefix(ops[i].name, "Source: ") {
					if lag, ok := got[ops[i].metric+".pendingRecords"]; ok {
						n := int64(max(lag, 0))
						out.ProcessingLag = &n
					}
				}
				if level != "" {
					b := api.JobNodeBackpressure(level)
					nodes[i].Backpressure = &b
				}
			}
		})
	}
	wg.Go(func() {
		c, err := f.Checkpoints(ctx, id)
		if err != nil {
			return
		}
		out.CheckpointsCompleted, out.CheckpointsFailed = c.Counts.Completed, c.Counts.Failed
		out.LastCheckpoint, out.LastFailedCheckpoint = checkpoint(c.Newest()), checkpoint(c.Latest.Failed)
	})
	wg.Go(func() {
		all, _ := f.Exceptions(ctx, id)
		for _, e := range all {
			out.Exceptions = append(out.Exceptions, api.JobException{At: e.At, Message: e.Message})
		}
	})
	wg.Go(func() {
		if g, err := k.Group(ctx, pipeline.Group(slug)); err == nil {
			_, source := pipeline.SourceOf(spec)
			var lag int64
			known := false
			for _, p := range g.Partitions {
				if p.Topic == source.Topic && p.Lag != nil {
					lag, known = lag+*p.Lag, true
				}
			}
			if known {
				out.CommittedLag = &lag
			}
		}
	})
	wg.Wait()
	if out.ProcessingLag == nil && job.Healthy() && out.CommittedLag != nil && *out.CommittedLag == 0 {
		// A source that has read nothing yet has no such metric, but it is never behind its own commits.
		out.ProcessingLag = out.CommittedLag
	}
	out.Nodes = nodes
	return out, nil
}

func fill(n *api.JobNode, o operator, got map[string]float64) {
	count := func(name string) *int64 {
		v, ok := got[o.metric+"."+name]
		if !ok {
			return nil
		}
		i := int64(v)
		return &i
	}
	n.Received, n.Passed, n.Failed = count("numRecordsIn"), count("numRecordsOut"), count("failed")
	rate, ok := got[o.metric+".numRecordsInPerSecond"]
	if strings.HasPrefix(o.name, "Source: ") {
		// What a source receives is what it reads.
		n.Received = n.Passed
		rate, ok = got[o.metric+".numRecordsOutPerSecond"]
	}
	if w := count("written"); w != nil {
		n.Passed = w
	}
	if strings.HasSuffix(o.name, ": Writer") {
		n.Passed = n.Received
	}
	if ok {
		r := math.Round(rate*10) / 10
		n.ReceivedPerSecond = &r
	}
}

func checkpoint(c *flink.Checkpoint) *api.JobCheckpoint {
	if c == nil {
		return nil
	}
	out := &api.JobCheckpoint{Id: c.ID, At: time.UnixMilli(c.Triggered).UTC(), DurationMs: c.Duration, SizeBytes: c.Size, Savepoint: c.Savepoint}
	if c.Path != "" {
		out.Path = &c.Path
	}
	if c.Failure != "" {
		out.Failure = &c.Failure
	}
	return out
}
