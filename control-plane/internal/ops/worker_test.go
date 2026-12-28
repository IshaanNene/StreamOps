package ops

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/store"
)

// fakeStore holds one operation.
type fakeStore struct {
	mu      sync.Mutex
	op      store.Operation
	queued  bool
	retries int
	problem *api.Problem
	done    bool
}

func (f *fakeStore) ClaimOperation(context.Context, time.Duration) (store.Operation, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.queued {
		return f.op, false, nil
	}
	f.queued = false
	f.op.Attempts++
	return f.op, true, nil
}

func (f *fakeStore) RetryOperation(context.Context, store.Operation, time.Duration) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.retries++
	f.queued = true
	return nil
}

func (f *fakeStore) FinishOperation(_ context.Context, op store.Operation, p *api.Problem) (store.Operation, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.problem, f.done = p, true
	return op, true, nil
}

func drive(t *testing.T, run func(attempt int) error) (*fakeStore, int) {
	t.Helper()
	f := &fakeStore{queued: true, op: store.Operation{Operation: api.Operation{Kind: api.TopicCreate}}}
	hooks := 0
	w := NewWorker(f, func(string, any) {}, map[api.OperationKind]Handler{api.TopicCreate: {
		Run:    func(_ context.Context, op store.Operation) error { return run(op.Attempts) },
		Failed: func(context.Context, store.Operation, error) error { hooks++; return nil },
	}})
	for w.step(context.Background()) {
	}
	if !f.done {
		t.Fatal("operation never finished")
	}
	return f, hooks
}

func TestRetriesOutagesThenSucceeds(t *testing.T) {
	f, hooks := drive(t, func(n int) error {
		if n < 3 {
			return apperr.Unavailable("kafka", errors.New("refused"))
		}
		return nil
	})
	if f.retries != 2 || f.problem != nil || hooks != 0 {
		t.Errorf("retries=%d problem=%v hooks=%d", f.retries, f.problem, hooks)
	}
}

func TestGivesUpOnALongOutage(t *testing.T) {
	f, hooks := drive(t, func(int) error { return apperr.Unavailable("kafka", errors.New("refused")) })
	if f.retries != maxAttempts-1 || f.problem == nil || f.problem.Code != apperr.CodeUnavailable || hooks != 1 {
		t.Errorf("retries=%d problem=%+v hooks=%d", f.retries, f.problem, hooks)
	}
}

func TestDoesNotRetryRealErrors(t *testing.T) {
	f, hooks := drive(t, func(int) error { return apperr.Conflict("exists") })
	if f.retries != 0 || f.problem == nil || f.problem.Code != apperr.CodeConflict || hooks != 1 {
		t.Errorf("retries=%d problem=%+v hooks=%d", f.retries, f.problem, hooks)
	}
}

// Stopping the control plane must not cut an operation in half.
func TestShutdownFinishesTheOperationInHand(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeStore{queued: true, op: store.Operation{Operation: api.Operation{Kind: api.TopicCreate}}}
		ctx, stop := context.WithCancel(t.Context())
		var cut error
		w := NewWorker(f, func(string, any) {}, map[api.OperationKind]Handler{api.TopicCreate: {
			Run: func(ctx context.Context, _ store.Operation) error {
				stop()
				time.Sleep(5 * time.Second)
				cut = ctx.Err()
				return nil
			},
		}})
		w.Run(ctx)
		if !f.done || f.problem != nil || cut != nil {
			t.Errorf("done=%v problem=%v context=%v", f.done, f.problem, cut)
		}
	})
}

// A handler that never returns is given up on, so its worker is not lost.
func TestStuckOperationTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &fakeStore{queued: true, op: store.Operation{Operation: api.Operation{Kind: api.TopicCreate}}}
		w := NewWorker(f, func(string, any) {}, map[api.OperationKind]Handler{api.TopicCreate: {
			Run: func(ctx context.Context, _ store.Operation) error { <-ctx.Done(); return ctx.Err() },
		}})
		began := time.Now()
		w.step(t.Context())
		if took := time.Since(began); f.problem == nil || took != timeout || took >= lease {
			t.Errorf("problem=%v after %s, lease %s", f.problem, took, lease)
		}
	})
}

func TestUnknownKindFails(t *testing.T) {
	f := &fakeStore{queued: true, op: store.Operation{Operation: api.Operation{Kind: "future.kind"}}}
	w := NewWorker(f, func(string, any) {}, nil)
	w.step(t.Context())
	if !f.done || f.problem == nil || f.problem.Code != apperr.CodeInvalid {
		t.Errorf("done=%v problem=%+v", f.done, f.problem)
	}
}
