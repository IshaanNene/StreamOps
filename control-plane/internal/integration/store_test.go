//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/store"
)

// newStore gives each test its own database.
func newStore(t *testing.T) (context.Context, *store.Store) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	url := env("TEST_DATABASE_URL", "postgres://test:test@127.0.0.1:35432/test")
	conn := must[*pgx.Conn](t)(pgx.Connect(ctx, url))
	defer conn.Close(ctx)
	name := strings.ReplaceAll("t_"+uuid.NewString(), "-", "")
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		t.Fatal(err)
	}
	s := must[*store.Store](t)(store.Open(url[:strings.LastIndex(url, "/")+1] + name))
	t.Cleanup(s.Close)
	return ctx, s
}

func ready(t *testing.T) (context.Context, *store.Store) {
	t.Helper()
	ctx, s := newStore(t)
	if err := s.MigrateUntilReady(ctx); err != nil {
		t.Fatal(err)
	}
	return ctx, s
}

func topicOp(key, name string) store.NewOperation {
	return store.NewOperation{Kind: api.TopicCreate, TargetType: "topic", TargetID: name, IdempotencyKey: key,
		Input: map[string]string{"name": name}, Request: map[string]string{"name": name}}
}

func TestConcurrentMigrations(t *testing.T) {
	t.Parallel()
	ctx, s := newStore(t)
	_, err := s.GetOperation(ctx, uuid.New())
	wantCode(t, err, apperr.CodeUnavailable) // not migrated yet
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			if err := s.MigrateUntilReady(ctx); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
}

func TestIdempotencyKeys(t *testing.T) {
	t.Parallel()
	ctx, s := ready(t)
	var ids sync.Map
	var wg sync.WaitGroup
	var extra atomic.Int32
	for range 8 { // a double-clicked button
		wg.Go(func() {
			op, err := s.CreateOperation(ctx, topicOp("same-key", "a"), func(pgx.Tx) error { extra.Add(1); return nil })
			if err != nil {
				t.Error(err)
			}
			ids.Store(op.Id, true)
		})
	}
	wg.Wait()
	n := 0
	ids.Range(func(any, any) bool { n++; return true })
	if n != 1 || extra.Load() != 1 {
		t.Errorf("%d operations and %d side effects, want 1 and 1", n, extra.Load())
	}
	_, err := s.CreateOperation(ctx, topicOp("same-key", "b"), nil)
	wantCode(t, err, apperr.CodeIdempotency)
}

func TestLeases(t *testing.T) {
	t.Parallel()
	ctx, s := ready(t)
	must[store.Operation](t)(s.CreateOperation(ctx, topicOp("lease-key", "a"), nil))
	old, ok, err := s.ClaimOperation(ctx, 50*time.Millisecond)
	if err != nil || !ok {
		t.Fatal("nothing to claim", err)
	}
	if _, ok, _ := s.ClaimOperation(ctx, time.Minute); ok {
		t.Fatal("two workers claimed the same operation")
	}
	time.Sleep(100 * time.Millisecond)
	fresh, ok, err := s.ClaimOperation(ctx, time.Minute)
	if err != nil || !ok || fresh.Id != old.Id || fresh.Attempts != 2 {
		t.Fatalf("expired lease was not taken over: %+v %v", fresh, err)
	}
	if _, ok, err := s.FinishOperation(ctx, old, nil); ok || err != nil {
		t.Errorf("the old worker finished an operation it no longer owns (err %v)", err)
	}
	if err := s.RetryOperation(ctx, old, 0); err != nil {
		t.Fatal(err)
	}
	if op := must[store.Operation](t)(s.GetOperation(ctx, old.Id)); op.State != api.OperationStateRunning {
		t.Errorf("the old worker changed the state to %s", op.State)
	}
	problem := apperr.Conflict("exists").Problem()
	done, ok, err := s.FinishOperation(ctx, fresh, &problem)
	if err != nil || !ok || done.State != api.OperationStateFailed || done.Error.Code != apperr.CodeConflict || done.FinishedAt == nil {
		t.Errorf("done = %+v ok=%v err=%v", done, ok, err)
	}
	if _, ok, _ := s.ClaimOperation(ctx, time.Minute); ok {
		t.Error("a finished operation was claimed again")
	}
}

func TestRuns(t *testing.T) {
	t.Parallel()
	ctx, s := ready(t)
	if empty := must[[]api.GeneratorRun](t)(s.ListRuns(ctx, nil, 5)); empty == nil {
		t.Error("no runs must encode as [], not null")
	}
	start := func(i int) (uuid.UUID, error) {
		id := uuid.Must(uuid.NewV7())
		_, err := s.CreateOperation(ctx, store.NewOperation{Kind: api.GeneratorStart, TargetType: "generator_run", TargetID: id.String(),
			IdempotencyKey: fmt.Sprintf("run-key-%d", i), Input: i, Request: json.RawMessage(`{}`)},
			func(tx pgx.Tx) error {
				return store.InsertRun(ctx, tx, id, api.GeneratorConfig{Topic: "t"}, int64(i), 4)
			})
		return id, err
	}
	var accepted, refused atomic.Int32
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Go(func() {
			if _, err := start(i); err == nil {
				accepted.Add(1)
			} else if apperr.From(err).Code == apperr.CodeConflict {
				refused.Add(1)
			} else {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if accepted.Load() != 4 || refused.Load() != 6 {
		t.Errorf("accepted %d and refused %d, want 4 and 6", accepted.Load(), refused.Load())
	}

	page := must[[]api.GeneratorRun](t)(s.ListRuns(ctx, nil, 3))
	rest := must[[]api.GeneratorRun](t)(s.ListRuns(ctx, &page[2].Id, 3))
	if len(page) != 3 || len(rest) != 1 {
		t.Fatalf("pages of %d and %d, want 3 and 1", len(page), len(rest))
	}
	id := rest[0].Id
	run, ok, err := s.UpdateRun(ctx, id, api.GeneratorRunStateCompleted, 10, 2, "")
	if err != nil || !ok || run.EndedAt == nil || run.Produced != 10 || run.Error != nil {
		t.Errorf("run = %+v ok=%v err=%v", run, ok, err)
	}
	if _, ok, _ := s.UpdateRun(ctx, id, api.GeneratorRunStateRunning, 5, 0, ""); ok {
		t.Error("a late update reopened a finished run")
	}
	if _, err := start(99); err != nil {
		t.Errorf("the finished run's slot was not freed: %v", err)
	}
}
