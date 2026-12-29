// Package reconcile makes Flink run what the control database says should run.
//
// Each step reads the stored state and Flink's, then does one thing. Anything
// that has to survive a crash is stored before Flink is asked to act on it, so a
// control plane killed at any point carries on without starting a second job.
package reconcile

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/flink"
	"github.com/IshaanNene/StreamOps/control-plane/internal/pipeline"
	"github.com/IshaanNene/StreamOps/control-plane/internal/store"
)

const (
	interval = 5 * time.Second
	// While something is starting or stopping, there is more to do soon.
	busyInterval = time.Second
	stepTimeout  = 40 * time.Second
	// A submission whose answer was lost may still be on its way for this long.
	submitGrace = 30 * time.Second
	// How long a job may wait for its tasks before it is shown as failing.
	startGrace = 2 * time.Minute
	// How long a savepoint may take before the job is cancelled instead.
	savepointGrace = 2 * time.Minute
	// How long a failing job must run before it counts as recovered. A job that
	// fails on every start is briefly RUNNING each time.
	steadyAfter = 10 * time.Second
)

type Store interface {
	Work(context.Context) ([]store.Work, error)
	GetPipeline(context.Context, uuid.UUID) (api.Pipeline, error)
	UpdateDeployment(context.Context, store.Deployment, store.Change) (bool, error)
	ReplaceDeployment(ctx context.Context, d store.Deployment, reason string, skipSnapshot bool) error
}

type Flink interface {
	Overview(context.Context) (flink.Overview, error)
	Submit(ctx context.Context, jobID, arg, snapshot string) error
	Job(context.Context, string) (flink.Job, error)
	Cancel(context.Context, string) error
	StopWithSavepoint(ctx context.Context, id, trigger string) error
	Savepoint(ctx context.Context, id, trigger string) (string, bool, error)
	Checkpoints(context.Context, string) (flink.Checkpoints, error)
	Exceptions(context.Context, string) ([]flink.Exception, error)
}

type Kafka interface {
	CreatePipelineTopic(context.Context, string) error
	StartAtEnd(ctx context.Context, group, topic string) error
}

type Reconciler struct {
	store   Store
	flink   Flink
	kafka   Kafka
	publish func(string, any)
	wake    chan struct{}
	// Blocked, if set, is told which event a job is stuck on.
	Blocked func(context.Context, store.Deployment, flink.BlockingEvent, time.Time) error

	mu           sync.Mutex
	unknownSince *time.Time
}

func New(s Store, f Flink, k Kafka, publish func(string, any)) *Reconciler {
	return &Reconciler{store: s, flink: f, kafka: k, publish: publish, wake: make(chan struct{}, 1)}
}

// Wake runs a round now instead of at the next interval.
func (r *Reconciler) Wake() {
	select {
	case r.wake <- struct{}{}:
	default:
	}
}

// Label marks a pipeline whose state cannot be known because Flink is unreachable.
func (r *Reconciler) Label(p *api.Pipeline) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if p.Deployment != nil && p.Deployment.EndedAt == nil && p.Deployment.State != api.DeploymentStatePending {
		p.UnknownSince = r.unknownSince
	}
}

func (r *Reconciler) Run(ctx context.Context) {
	for {
		wait := interval
		if r.round(ctx) {
			wait = busyInterval
		}
		select {
		case <-ctx.Done():
			return
		case <-r.wake:
		case <-time.After(wait):
		}
	}
}

// round takes one step for every pipeline and reports whether any is in between states.
func (r *Reconciler) round(ctx context.Context) (busy bool) {
	work, err := r.store.Work(ctx)
	if err != nil || len(work) == 0 {
		return false // PostgreSQL being down is reported by the health probe
	}
	_, err = r.flink.Overview(ctx)
	if r.reachable(err == nil) {
		for _, w := range work {
			r.announce(ctx, w.PipelineID)
		}
	}
	if err != nil {
		return false
	}
	var wg sync.WaitGroup
	for _, w := range work {
		busy = busy || w.Active == nil || w.Next != nil || !w.Running || w.Active.State == api.DeploymentStateStarting
		wg.Go(func() {
			// Shutdown must not leave a submission half recorded.
			ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), stepTimeout)
			defer cancel()
			if err := r.step(ctx, w); err != nil {
				slog.Warn("reconcile", "pipeline", w.PipelineID, "error", err)
			}
		})
	}
	wg.Wait()
	return busy
}

// reachable records whether Flink answered and reports whether that changed.
func (r *Reconciler) reachable(ok bool) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if ok == (r.unknownSince == nil) {
		return false
	}
	r.unknownSince = nil
	if !ok {
		now := time.Now().UTC()
		r.unknownSince = &now
	}
	return true
}

func (r *Reconciler) step(ctx context.Context, w store.Work) error {
	switch {
	case w.Active == nil && w.Next != nil && w.Running:
		return r.start(ctx, *w.Next, w.Last)
	case w.Active == nil:
		return nil
	case w.Active.State == api.DeploymentStateStopping:
		return r.finishStop(ctx, *w.Active)
	case !w.Running || w.Next != nil:
		return r.beginStop(ctx, *w.Active)
	}
	return r.observe(ctx, *w.Active)
}

// change stores a new state and tells the console, if something really changed.
func (r *Reconciler) change(ctx context.Context, d *store.Deployment, c store.Change) error {
	same := c.State == d.State
	for _, f := range []struct{ old, new *string }{{d.RestoredFrom, c.RestoredFrom}, {d.LastCheckpoint, c.LastCheckpoint},
		{d.FinalSnapshot, c.FinalSnapshot}, {&d.StopTrigger, c.StopTrigger}, {d.Error, c.Error}} {
		same = same && (f.new == nil || *f.new == text(f.old))
	}
	if same {
		return nil
	}
	ok, err := r.store.UpdateDeployment(ctx, *d, c)
	if err != nil {
		return err
	}
	if !ok {
		return errors.New("the deployment changed in the meantime")
	}
	if c.State != d.State {
		slog.Info("deployment", "pipeline", d.Slug, "version", d.Version, "job", d.FlinkJobId, "from", d.State, "to", c.State, "error", text(c.Error))
	}
	d.State = c.State
	r.announce(ctx, d.PipelineID)
	return nil
}

func (r *Reconciler) announce(ctx context.Context, id uuid.UUID) {
	if p, err := r.store.GetPipeline(ctx, id); err == nil {
		r.Label(&p)
		r.publish("pipeline", p)
	}
}

func text(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

// position is where the pipeline got to: the best snapshot of its last deployment.
func position(last *store.Deployment) string {
	if last == nil {
		return ""
	}
	for _, s := range []*string{last.FinalSnapshot, last.LastCheckpoint, last.RestoredFrom} {
		if s != nil {
			return *s
		}
	}
	return "" // committed Kafka offsets then decide, which is never ahead of what was processed
}

func (r *Reconciler) start(ctx context.Context, d store.Deployment, last *store.Deployment) error {
	err := r.kafka.CreatePipelineTopic(ctx, pipeline.DeadLetterTopic(d.Slug))
	if err == nil {
		err = r.kafka.CreatePipelineTopic(ctx, pipeline.ReplayTopic(d.Slug))
	}
	if _, source := pipeline.SourceOf(d.Spec); err == nil && source.StartFrom == "latest" {
		err = r.kafka.StartAtEnd(ctx, pipeline.Group(d.Slug), source.Topic)
	}
	if err != nil {
		waiting := "Waiting to start: " + err.Error()
		return errors.Join(err, r.change(ctx, &d, store.Change{State: d.State, Error: &waiting}))
	}
	from, none := position(last), ""
	if d.SkipSnapshot {
		from = ""
	}
	if err := r.change(ctx, &d, store.Change{State: api.DeploymentStateStarting, RestoredFrom: &from, Error: &none}); err != nil {
		return err
	}
	d.RestoredFrom = &from
	return r.submit(ctx, d)
}

// Argument is what the runner receives.
func Argument(d store.Deployment) (string, error) {
	b, err := json.Marshal(map[string]any{"slug": d.Slug, "versionId": d.VersionId, "deploymentId": d.Id, "spec": d.Spec})
	return base64.StdEncoding.EncodeToString(b), err
}

func (r *Reconciler) submit(ctx context.Context, d store.Deployment) error {
	arg, err := Argument(d)
	if err != nil {
		return err
	}
	err = r.flink.Submit(ctx, d.FlinkJobId, arg, text(d.RestoredFrom))
	var refused *flink.Rejected
	if !errors.As(err, &refused) {
		return err // nil, or Flink is unreachable and the next round looks for the job
	}
	switch job, jobErr := r.flink.Job(ctx, d.FlinkJobId); {
	case jobErr == nil && !job.Ended():
		return nil // refused because it already runs
	case jobErr != nil && !errors.Is(jobErr, flink.ErrNotFound):
		return jobErr
	}
	return r.fail(ctx, d, refused.Message)
}

func (r *Reconciler) fail(ctx context.Context, d store.Deployment, reason string) error {
	if text(d.RestoredFrom) != "" && d.StartedAt == nil && snapshotMissing(reason) {
		slog.Warn("the snapshot is gone, resuming from committed offsets", "pipeline", d.Slug, "snapshot", *d.RestoredFrom)
		return r.replace(ctx, d, "The snapshot to resume from no longer exists. Started again from the offsets committed in Kafka.", true)
	}
	return r.change(ctx, &d, store.Change{State: api.DeploymentStateFailed, Error: &reason})
}

func snapshotMissing(reason string) bool {
	return strings.Contains(reason, "Cannot find checkpoint or savepoint") || strings.Contains(reason, "Cannot find meta data file")
}

func (r *Reconciler) replace(ctx context.Context, d store.Deployment, reason string, skipSnapshot bool) error {
	err := r.store.ReplaceDeployment(ctx, d, reason, skipSnapshot)
	r.announce(ctx, d.PipelineID)
	return err
}

func (r *Reconciler) observe(ctx context.Context, d store.Deployment) error {
	job, err := r.flink.Job(ctx, d.FlinkJobId)
	if errors.Is(err, flink.ErrNotFound) {
		if d.State == api.DeploymentStateStarting {
			return r.submit(ctx, d)
		}
		return r.replace(ctx, d, "Flink lost the job, most likely because its JobManager restarted. It was started again.", false)
	}
	if err != nil {
		return err
	}
	c := store.Change{State: d.State}
	if k, err := r.flink.Checkpoints(ctx, d.FlinkJobId); err == nil && k.Newest() != nil && k.Newest().Path != "" {
		c.LastCheckpoint = &k.Newest().Path
	}
	if job.Healthy() {
		if d.State != api.DeploymentStateFailing || job.Uptime() >= steadyAfter {
			none := ""
			c.State, c.Error = api.DeploymentStateRunning, &none
		}
		return r.change(ctx, &d, c)
	}

	why := ""
	if all, err := r.flink.Exceptions(ctx, d.FlinkJobId); err == nil && len(all) > 0 {
		why = all[0].Message
		if b, ok := flink.Blocking(all[0].Trace); ok && r.Blocked != nil {
			if err := r.Blocked(ctx, d, b, all[0].At); err != nil {
				slog.Warn("record the event a job is stuck on", "pipeline", d.Slug, "error", err)
			}
		}
	}
	switch {
	case job.Ended():
		if why == "" {
			why = "The job ended outside StreamOps. Flink reports " + job.State + "."
		}
		if c.LastCheckpoint != nil {
			if err := r.change(ctx, &d, c); err != nil {
				return err
			}
		}
		return r.fail(ctx, d, why)
	case d.State == api.DeploymentStateStarting && why == "" && time.Since(d.StateAt) < startGrace:
	default:
		if why == "" {
			why = "Its tasks are not running. Flink may have no free slots."
		}
		c.State, c.Error = api.DeploymentStateFailing, &why
	}
	return r.change(ctx, &d, c)
}

func (r *Reconciler) beginStop(ctx context.Context, d store.Deployment) error {
	job, err := r.flink.Job(ctx, d.FlinkJobId)
	switch {
	case errors.Is(err, flink.ErrNotFound):
		if d.State == api.DeploymentStateStarting && time.Since(d.StateAt) < submitGrace {
			return nil // it may still appear, and must not be left behind
		}
		return r.stopped(ctx, d, "")
	case err != nil:
		return err
	case job.Ended():
		return r.stopped(ctx, d, "")
	case !job.Healthy():
		// A savepoint needs every task. The latest checkpoint is kept when a job is cancelled.
		if err := r.change(ctx, &d, store.Change{State: api.DeploymentStateStopping}); err != nil {
			return err
		}
		return r.flink.Cancel(ctx, d.FlinkJobId)
	}
	trigger := store.NewJobID()
	if err := r.change(ctx, &d, store.Change{State: api.DeploymentStateStopping, StopTrigger: &trigger}); err != nil {
		return err
	}
	return r.flink.StopWithSavepoint(ctx, d.FlinkJobId, trigger)
}

func (r *Reconciler) finishStop(ctx context.Context, d store.Deployment) error {
	job, err := r.flink.Job(ctx, d.FlinkJobId)
	if errors.Is(err, flink.ErrNotFound) {
		return r.stopped(ctx, d, "")
	}
	if err != nil {
		return err
	}
	if d.StopTrigger == "" {
		if job.Ended() {
			return r.stopped(ctx, d, "")
		}
		return r.flink.Cancel(ctx, d.FlinkJobId)
	}
	location, done, err := r.flink.Savepoint(ctx, d.FlinkJobId, d.StopTrigger)
	var refused *flink.Rejected
	switch {
	case job.Ended() && (err == nil || errors.Is(err, flink.ErrNotFound) || errors.As(err, &refused)):
		return r.stopped(ctx, d, location)
	case errors.Is(err, flink.ErrNotFound):
		return r.flink.StopWithSavepoint(ctx, d.FlinkJobId, d.StopTrigger) // the first request never arrived
	case errors.As(err, &refused):
		return r.giveUpSavepoint(ctx, d, refused.Message)
	case err != nil:
		return err
	case time.Since(d.StateAt) > savepointGrace:
		return r.giveUpSavepoint(ctx, d, "It took too long.")
	case done:
		slog.Debug("savepoint written, waiting for the job to end", "pipeline", d.Slug)
	}
	return nil
}

func (r *Reconciler) giveUpSavepoint(ctx context.Context, d store.Deployment, why string) error {
	none, note := "", "The savepoint failed, so the job was cancelled and its latest checkpoint is used. "+why
	if err := r.change(ctx, &d, store.Change{State: d.State, StopTrigger: &none, Error: &note}); err != nil {
		return err
	}
	return r.flink.Cancel(ctx, d.FlinkJobId)
}

// stopped records the end and the best snapshot Flink still knows about.
func (r *Reconciler) stopped(ctx context.Context, d store.Deployment, savepoint string) error {
	c := store.Change{State: api.DeploymentStateStopped}
	k, err := r.flink.Checkpoints(ctx, d.FlinkJobId)
	switch {
	case err == nil && k.Newest() != nil && k.Newest().Path != "":
		c.LastCheckpoint = &k.Newest().Path
		if savepoint == "" && k.Newest().Savepoint {
			savepoint = k.Newest().Path
		}
	case err != nil && apperr.From(err).Code == apperr.CodeUnavailable:
		return err // ending without it could repeat work that is already done
	}
	if savepoint != "" {
		c.FinalSnapshot = &savepoint
	}
	return r.change(ctx, &d, c)
}
