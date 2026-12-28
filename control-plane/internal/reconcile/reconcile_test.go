package reconcile

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/flink"
	"github.com/IshaanNene/StreamOps/control-plane/internal/store"
)

func init() { slog.SetLogLoggerLevel(slog.LevelError) }

// sim holds everything that outlives a control plane: the database and Flink.
// Events are numbered from 0, and a job's position is the next one it will read.
type sim struct {
	t  *testing.T
	mu sync.Mutex
	// Its own source, so that a seed that fails can be run again.
	rng *rand.Rand

	desired bool
	version uuid.UUID
	rows    []*store.Deployment

	jobs      map[string]*job
	restarts  int // of the JobManager
	starts    []string
	committed int64
	down      bool
	broken    bool // every job crash-loops
	noSavepts bool
}

type job struct {
	state      string
	since      time.Time
	pos        int64
	checkpoint int64 // -1 before the first
	savepoints map[string]string
}

func (s *sim) lock() func() { s.mu.Lock(); return s.mu.Unlock }

func live(j *job) bool { return !(flink.Job{State: j.state}).Ended() }

func (s *sim) check() {
	n := 0
	for _, j := range s.jobs {
		if live(j) {
			n++
		}
	}
	if n > 1 {
		s.t.Fatalf("%d jobs are running at once", n)
	}
}

// work lets time pass in Flink: jobs read events and take checkpoints.
func (s *sim) work() {
	defer s.lock()()
	for _, j := range s.jobs {
		if !live(j) {
			continue
		}
		if s.broken {
			j.state, j.since = "RESTARTING", time.Now()
			continue
		}
		if j.state != "RUNNING" {
			j.state, j.since = "RUNNING", time.Now()
			if j.checkpoint >= 0 {
				j.pos = j.checkpoint
			}
			continue
		}
		j.pos += 10
		if s.rng.IntN(2) == 0 {
			j.checkpoint, s.committed = j.pos, j.pos
		}
	}
}

// plane is one life of the control plane. When its budget runs out it is dead:
// its last call may or may not have taken effect, and nothing after it does.
type plane struct {
	*sim
	budget int
	late   bool // the fatal call takes effect, but the answer is lost
}

var errDead = errors.New("the control plane is dead")

func (p *plane) call(f func() error) error {
	defer p.lock()()
	p.budget--
	if p.budget < 0 {
		return errDead
	}
	if p.budget == 0 {
		if p.late {
			_ = f()
		}
		return errDead
	}
	return f()
}

func (p *plane) flink(f func() error) error {
	return p.call(func() error {
		if p.down {
			return apperr.Unavailable("flink", errors.New("refused"))
		}
		return f()
	})
}

func (p *plane) Work(context.Context) (out []store.Work, err error) {
	return out, p.call(func() error {
		w := store.Work{Running: p.desired}
		for _, d := range p.rows {
			c := *d
			switch d.State {
			case api.DeploymentStatePending:
				w.Next = &c
			case api.DeploymentStateStopped, api.DeploymentStateFailed:
				w.Last = &c
			default:
				if w.Active != nil {
					p.t.Fatal("two active deployments")
				}
				w.Active = &c
			}
		}
		if w.Next != nil || w.Active != nil {
			out = append(out, w)
		}
		return nil
	})
}

func (p *plane) GetPipeline(context.Context, uuid.UUID) (api.Pipeline, error) {
	return api.Pipeline{}, nil
}

func (p *plane) UpdateDeployment(_ context.Context, d store.Deployment, c store.Change) (ok bool, err error) {
	return ok, p.call(func() error {
		ok = p.apply(d, c)
		return nil
	})
}

func (s *sim) apply(d store.Deployment, c store.Change) bool {
	for _, r := range s.rows {
		if r.Id != d.Id || r.State != d.State {
			continue
		}
		if r.State != c.State {
			r.State, r.StateAt = c.State, time.Now()
		}
		set := func(dst **string, v *string) {
			if v != nil {
				if *dst = v; *v == "" {
					*dst = nil
				}
			}
		}
		set(&r.RestoredFrom, c.RestoredFrom)
		set(&r.LastCheckpoint, c.LastCheckpoint)
		set(&r.FinalSnapshot, c.FinalSnapshot)
		set(&r.Error, c.Error)
		if c.StopTrigger != nil {
			r.StopTrigger = *c.StopTrigger
		}
		if c.State == api.DeploymentStateRunning && r.StartedAt == nil {
			now := time.Now()
			r.StartedAt = &now
		}
		return true
	}
	return false
}

func (s *sim) queue(skip bool) {
	kept := s.rows[:0:0]
	for _, r := range s.rows {
		if r.State != api.DeploymentStatePending {
			kept = append(kept, r)
		}
	}
	d := &store.Deployment{SkipSnapshot: skip, Slug: "p"}
	d.Id, d.VersionId, d.State, d.FlinkJobId, d.StateAt = uuid.New(), s.version, api.DeploymentStatePending, store.NewJobID(), time.Now()
	s.rows = append(kept, d)
}

func (p *plane) ReplaceDeployment(_ context.Context, d store.Deployment, reason string, skip bool) error {
	return p.call(func() error {
		if !p.apply(d, store.Change{State: api.DeploymentStateFailed, Error: &reason}) || !p.desired {
			return nil
		}
		for _, r := range p.rows {
			if r.State == api.DeploymentStatePending {
				return nil
			}
		}
		p.queue(skip)
		return nil
	})
}

func (p *plane) Overview(context.Context) (flink.Overview, error) {
	return flink.Overview{}, p.flink(func() error { return nil })
}

func (p *plane) Submit(_ context.Context, id, _, snapshot string) error {
	return p.flink(func() error {
		if _, twice := p.jobs[id]; twice {
			return &flink.Rejected{Status: 500, Message: "DuplicateJobSubmissionException: Job has already been submitted."}
		}
		j := &job{state: "RUNNING", since: time.Now(), pos: p.committed, checkpoint: -1, savepoints: map[string]string{}}
		if snapshot != "" {
			if _, err := fmt.Sscanf(snapshot, "at-%d", &j.pos); err != nil {
				p.t.Fatal(snapshot)
			}
			j.checkpoint = j.pos
		}
		// Whatever the last checkpoint covered is done; the rest must be read again.
		if j.pos > p.committed {
			p.t.Fatalf("job starts at %d but only events up to %d are done: some would be skipped", j.pos, p.committed)
		}
		add := func() {
			p.jobs[id] = j
			p.starts = append(p.starts, id)
			p.check()
		}
		if p.budget == 0 {
			// The request is still on its way when the control plane dies. Flink
			// refuses it if the job was submitted again by then, and a JobManager
			// that restarts drops it.
			restarts := p.restarts
			time.AfterFunc(time.Duration(p.rng.IntN(20))*time.Second, func() {
				defer p.lock()()
				if _, twice := p.jobs[id]; !twice && p.restarts == restarts {
					add()
				}
			})
			return nil
		}
		add()
		return nil
	})
}

func (s *sim) find(id string) (*job, error) {
	if j := s.jobs[id]; j != nil {
		return j, nil
	}
	return nil, flink.ErrNotFound
}

func (p *plane) Job(_ context.Context, id string) (out flink.Job, err error) {
	return out, p.flink(func() error {
		j, err := p.find(id)
		if err == nil {
			out = flink.Job{ID: id, State: j.state, Vertices: []flink.Vertex{{Status: j.state, Duration: time.Since(j.since).Milliseconds()}}}
		}
		return err
	})
}

func (p *plane) Cancel(_ context.Context, id string) error {
	return p.flink(func() error {
		j, err := p.find(id)
		if err == nil && live(j) {
			j.state = "CANCELED"
		}
		return err
	})
}

func (p *plane) StopWithSavepoint(_ context.Context, id, trigger string) error {
	return p.flink(func() error {
		j, err := p.find(id)
		if err != nil {
			return err
		}
		if _, again := j.savepoints[trigger]; again {
			return nil
		}
		if j.state != "RUNNING" || p.noSavepts {
			j.savepoints[trigger] = ""
			return nil
		}
		j.checkpoint, p.committed, j.state = j.pos, j.pos, "FINISHED"
		j.savepoints[trigger] = fmt.Sprintf("at-%d", j.pos)
		return nil
	})
}

func (p *plane) Savepoint(_ context.Context, id, trigger string) (loc string, done bool, err error) {
	return loc, done, p.flink(func() error {
		j, err := p.find(id)
		if err != nil {
			return err
		}
		var asked bool
		if loc, asked = j.savepoints[trigger]; !asked {
			return flink.ErrNotFound
		}
		if done = true; loc == "" {
			return &flink.Rejected{Status: 500, Message: "savepoint failed"}
		}
		return nil
	})
}

func (p *plane) Checkpoints(_ context.Context, id string) (out flink.Checkpoints, err error) {
	return out, p.flink(func() error {
		j, err := p.find(id)
		if err == nil && j.checkpoint >= 0 {
			out.Latest.Completed = &flink.Checkpoint{Path: fmt.Sprintf("at-%d", j.checkpoint)}
		}
		return err
	})
}

func (p *plane) Exceptions(context.Context, string) ([]flink.Exception, error) {
	return []flink.Exception{{Message: "it broke"}}, p.flink(func() error { return nil })
}

func (p *plane) CreateDeadLetterTopic(context.Context, string) error {
	return p.call(func() error { return nil })
}
func (p *plane) StartAtEnd(context.Context, string, string) error { return nil }

// TestSurvivesBeingKilled kills the control plane at random points while users
// change their minds and Flink misbehaves. Whatever happens, there is never more
// than one job, no event is skipped, and the last wish comes true.
func TestSurvivesBeingKilled(t *testing.T) {
	for seed := range uint64(400) {
		t.Run(fmt.Sprint(seed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				rng := rand.New(rand.NewPCG(seed, 1))
				s := &sim{t: t, rng: rand.New(rand.NewPCG(seed, 2)), jobs: map[string]*job{}}
				ctx, end := context.WithCancel(t.Context())
				defer end()
				var trace []string

				for range 12 {
					func() {
						defer s.lock()()
						switch a := rng.IntN(9); a {
						case 0, 1, 2:
							s.desired, s.version = true, uuid.New()
							s.queue(false)
							trace = append(trace, "deploy")
						case 3:
							s.desired = false
							for i := len(s.rows) - 1; i >= 0; i-- {
								if s.rows[i].State == api.DeploymentStatePending {
									s.rows = append(s.rows[:i:i], s.rows[i+1:]...)
								}
							}
							trace = append(trace, "stop")
						case 4:
							clear(s.jobs) // the JobManager restarted
							s.restarts++
							trace = append(trace, "jobs lost")
						case 5:
							s.broken = !s.broken
							trace = append(trace, fmt.Sprint("broken=", s.broken))
						case 6:
							s.down = !s.down
							trace = append(trace, fmt.Sprint("down=", s.down))
						case 7:
							s.noSavepts = !s.noSavepts
						}
					}()
					p := &plane{sim: s, budget: 1 + rng.IntN(25), late: rng.IntN(2) == 0}
					life, kill := context.WithCancel(ctx)
					go New(p, p, p, func(string, any) {}).Run(life)
					for range rng.IntN(15) {
						time.Sleep(time.Second)
						s.work()
					}
					kill()
					synctest.Wait()
				}

				unlock := s.lock()
				s.broken, s.down, s.noSavepts = false, false, false
				unlock()
				p := &plane{sim: s, budget: 1 << 30}
				go New(p, p, p, func(string, any) {}).Run(ctx)
				for range 200 {
					time.Sleep(time.Second)
					s.work()
				}
				defer s.lock()()
				s.check()
				var running []*store.Deployment
				for _, d := range s.rows {
					switch d.State {
					case api.DeploymentStateRunning:
						running = append(running, d)
					case api.DeploymentStateStopped, api.DeploymentStateFailed:
					default:
						t.Errorf("a deployment is still %s", d.State)
					}
				}
				jobs := 0
				for id, j := range s.jobs {
					if live(j) {
						jobs++
						if len(running) == 1 && running[0].FlinkJobId != id {
							t.Error("the running job is not the one on record")
						}
					}
				}
				want := 0
				if s.desired {
					want = 1
				}
				if len(running) != want || jobs != want || (want == 1 && running[0].VersionId != s.version) {
					t.Errorf("%d deployments and %d jobs run, want %d, after %v", len(running), jobs, want, trace)
				}
				end()
				s.mu.Unlock()
				synctest.Wait()
				s.mu.Lock()
			})
		})
	}
}
