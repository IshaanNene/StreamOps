//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/sinkdb"
	"github.com/IshaanNene/StreamOps/control-plane/internal/store"
)

func pipelineSpec(topic string) api.PipelineSpec {
	return api.PipelineSpec{ApiVersion: api.Streamopsv1, Parallelism: 1, CheckpointIntervalMs: 1000, Edges: [][]string{{"in", "out"}},
		Nodes: []api.PipelineNode{{Id: "in", Kind: api.SourceKafka, Config: json.RawMessage(`{"topic":"` + topic + `","startFrom":"earliest"}`)},
			{Id: "out", Kind: api.SinkKafka, Config: json.RawMessage(`{"topic":"copy"}`)}}}
}

type pipelineTest struct {
	*testing.T
	ctx context.Context
	s   *store.Store
	id  uuid.UUID
}

func (t *pipelineTest) do(kind api.OperationKind, f func(pgx.Tx) error) error {
	_, err := t.s.CreateOperation(t.ctx, store.NewOperation{Kind: kind, TargetType: "pipeline", TargetID: t.id.String(), IdempotencyKey: uuid.NewString()}, f)
	return err
}

func (t *pipelineTest) ok(err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func (t *pipelineTest) version(n int) api.PipelineVersion {
	t.Helper()
	d, err := t.s.GetPipelineDetail(t.ctx, t.id)
	t.ok(err)
	for _, v := range d.Versions {
		if v.Version == n {
			return v
		}
	}
	t.Fatalf("no version %d", n)
	return api.PipelineVersion{}
}

func (t *pipelineTest) deploy(n int, allow bool) error {
	v := t.version(n)
	return t.do(api.PipelineDeploy, func(tx pgx.Tx) error { return store.Deploy(t.ctx, tx, t.id, v, allow) })
}

// work returns the only pipeline that needs attention.
func (t *pipelineTest) work() store.Work {
	t.Helper()
	w, err := t.s.Work(t.ctx)
	t.ok(err)
	if len(w) != 1 {
		t.Fatalf("%d pipelines need work", len(w))
	}
	return w[0]
}

func (t *pipelineTest) move(d *store.Deployment, c store.Change) {
	t.Helper()
	ok, err := t.s.UpdateDeployment(t.ctx, *d, c)
	t.ok(err)
	if !ok {
		t.Fatalf("could not move from %s to %s", d.State, c.State)
	}
}

func newPipeline(t *testing.T) *pipelineTest {
	ctx, s := ready(t)
	p := &pipelineTest{t, ctx, s, uuid.Must(uuid.NewV7())}
	p.ok(p.do(api.PipelineCreate, func(tx pgx.Tx) error {
		return store.InsertPipeline(ctx, tx, p.id, api.CreatePipelineRequest{Name: "Orders", Slug: "orders", Spec: pipelineSpec("orders")})
	}))
	return p
}

func TestDeploymentLife(t *testing.T) {
	t.Parallel()
	p := newPipeline(t)
	p.ok(p.deploy(1, false))
	first := p.work().Next
	if first == nil || first.Slug != "orders" || first.Spec.Nodes[0].Id != "in" || len(first.FlinkJobId) != 32 {
		t.Fatalf("got %+v", first)
	}
	p.ok(p.deploy(1, false)) // a second request replaces the first, which never ran
	w := p.work()
	if w.Active != nil || w.Next.Id == first.Id {
		t.Fatal("the waiting deployment was not replaced")
	}
	from, none, cp := "file:/a", "", "file:/b"
	p.move(w.Next, store.Change{State: api.DeploymentStateStarting, RestoredFrom: &from})
	if ok, err := p.s.UpdateDeployment(p.ctx, *w.Next, store.Change{State: api.DeploymentStateStarting}); ok || err != nil {
		t.Errorf("a stale step went through: %v, %v", ok, err)
	}
	p.move(p.work().Active, store.Change{State: api.DeploymentStateRunning, LastCheckpoint: &cp})
	p.ok(p.deploy(1, false))
	w = p.work()
	if w.Active == nil || w.Next == nil || *w.Active.LastCheckpoint != cp || *w.Active.RestoredFrom != from || w.Active.StartedAt == nil {
		t.Fatalf("got %+v", w)
	}
	// The database itself refuses a second active deployment.
	if _, err := p.s.UpdateDeployment(p.ctx, *w.Next, store.Change{State: api.DeploymentStateStarting}); err == nil {
		t.Fatal("two deployments are active")
	}
	if got, _ := p.s.GetPipeline(p.ctx, p.id); got.Deployment.Id != w.Active.Id {
		t.Error("the running deployment is not the current one")
	}
	p.move(w.Active, store.Change{State: api.DeploymentStateStopped, FinalSnapshot: &cp, RestoredFrom: &none})
	w = p.work()
	if w.Active != nil || w.Last == nil || w.Last.EndedAt == nil || w.Last.RestoredFrom != nil {
		t.Fatalf("got %+v", w)
	}
}

func TestLostJobIsQueuedAgain(t *testing.T) {
	t.Parallel()
	p := newPipeline(t)
	p.ok(p.deploy(1, false))
	p.move(p.work().Next, store.Change{State: api.DeploymentStateStarting})
	lost := p.work().Active
	p.ok(p.s.ReplaceDeployment(p.ctx, *lost, "gone", true))
	w := p.work()
	if w.Active != nil || w.Next == nil || !w.Next.SkipSnapshot || w.Next.FlinkJobId == lost.FlinkJobId || *w.Last.Error != "gone" {
		t.Fatalf("got %+v", w)
	}
	p.ok(p.s.ReplaceDeployment(p.ctx, *lost, "again", false)) // too late, so nothing happens
	if again := p.work(); again.Next.Id != w.Next.Id {
		t.Error("a stale step queued another deployment")
	}
	p.ok(p.do(api.PipelineStop, func(tx pgx.Tx) error { return store.Stop(p.ctx, tx, p.id) }))
	if all, _ := p.s.Work(p.ctx); len(all) != 0 {
		t.Errorf("a stopped pipeline still needs work: %+v", all)
	}
	wantCode(t, p.do(api.PipelineRestart, func(tx pgx.Tx) error { return store.Restart(p.ctx, tx, p.id) }), apperr.CodeConflict)
}

func TestChangingTheSourceNeedsConsent(t *testing.T) {
	t.Parallel()
	p := newPipeline(t)
	p.ok(p.do(api.PipelineSave, func(tx pgx.Tx) error { return store.InsertVersion(p.ctx, tx, p.id, pipelineSpec("payments"), nil) }))
	p.ok(p.deploy(2, false)) // nothing has run yet, so there is nothing to lose
	p.move(p.work().Next, store.Change{State: api.DeploymentStateStarting})
	err := p.deploy(1, false)
	wantCode(t, err, apperr.CodeStateLoss)
	if e := apperr.From(err); e.NodeID != "in" || !strings.Contains(e.Detail, "payments") {
		t.Errorf("got %+v", e)
	}
	if p.work().Next != nil {
		t.Error("the refused deploy was queued")
	}
	p.ok(p.deploy(1, true))
	if !p.work().Next.SkipSnapshot {
		t.Error("the old topic's snapshot would be used")
	}
}

func TestPipelineNamesAreUnique(t *testing.T) {
	t.Parallel()
	p := newPipeline(t)
	err := p.do(api.PipelineCreate, func(tx pgx.Tx) error {
		return store.InsertPipeline(p.ctx, tx, uuid.New(), api.CreatePipelineRequest{Name: "Other", Slug: "orders", Spec: pipelineSpec("x")})
	})
	wantCode(t, err, apperr.CodeConflict)
	_, err = p.s.GetPipeline(p.ctx, uuid.New())
	wantCode(t, err, apperr.CodeNotFound)
	_, err = p.s.GetVersion(p.ctx, uuid.New(), p.version(1).Id) // another pipeline's version
	wantCode(t, err, apperr.CodeNotFound)
}

func sinkDatabase(t *testing.T) (string, *pgx.Conn) {
	t.Helper()
	ctx := context.Background()
	url := env("TEST_DATABASE_URL", "postgres://test:test@127.0.0.1:35432/test")
	conn := must[*pgx.Conn](t)(pgx.Connect(ctx, url))
	defer conn.Close(ctx)
	name := "sink_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	url = url[:strings.LastIndex(url, "/")+1] + name
	db := must[*pgx.Conn](t)(pgx.Connect(ctx, url))
	t.Cleanup(func() { db.Close(ctx) })
	return url, db
}

func TestSinkCatalog(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	url, db := sinkDatabase(t)
	if _, err := db.Exec(ctx, `
		CREATE TABLE good (id bigint GENERATED ALWAYS AS IDENTITY, a text NOT NULL, b text NOT NULL DEFAULT '', c text, double text GENERATED ALWAYS AS (a || a) STORED,
			event_id text NOT NULL, event_ts timestamptz NOT NULL, gone text, UNIQUE (a, b));
		ALTER TABLE good DROP COLUMN gone;
		CREATE UNIQUE INDEX ON good (c) WHERE c <> '';
		CREATE TABLE plain (id text PRIMARY KEY, event_id text, event_ts timestamp);
		CREATE TABLE streamops_replay_ledger (id text);
		CREATE VIEW v AS SELECT * FROM good`); err != nil {
		t.Fatal(err)
	}
	got, err := sinkdb.New(url, "").Tables(ctx)
	if err != nil || len(got) != 2 {
		t.Fatalf("%+v, %v", got, err)
	}
	b, _ := json.Marshal(got[0])
	if want := `{"columns":[{"name":"id","required":false,"type":"bigint"},{"name":"a","required":true,"type":"text"},{"name":"b","required":false,"type":"text"},{"name":"c","required":false,"type":"text"},` +
		`{"name":"event_id","required":true,"type":"text"},{"name":"event_ts","required":true,"type":"timestamp with time zone"}],"keys":[["a","b"]],"name":"good"}`; string(b) != want {
		t.Errorf("got  %s\nwant %s", b, want)
	}
	if got[1].Problem == nil {
		t.Error("event_ts without a time zone was accepted")
	}
	_, err = sinkdb.New(url, "/does/not/exist").Tables(ctx)
	wantCode(t, err, apperr.CodeUnavailable)
}
