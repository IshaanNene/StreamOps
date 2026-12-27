// Package ops runs queued operations. Delivery is at-least-once: a handler may
// run again after a crash, so every handler must be safe to repeat.
package ops

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
	"github.com/IshaanNene/StreamOps/control-plane/internal/store"
)

const (
	workers     = 4
	maxAttempts = 5
	timeout     = 20 * time.Second
	lease       = 30 * time.Second // longer than timeout, so a live worker keeps its claim
)

type Store interface {
	ClaimOperation(context.Context, time.Duration) (store.Operation, bool, error)
	RetryOperation(context.Context, store.Operation, time.Duration) error
	FinishOperation(context.Context, store.Operation, *api.Problem) (store.Operation, bool, error)
}

type Handler struct {
	Run func(context.Context, store.Operation) error
	// Failed, if set, runs once the operation is given up on.
	Failed func(context.Context, store.Operation, error) error
}

type Worker struct {
	store    Store
	publish  func(name string, v any)
	handlers map[api.OperationKind]Handler
	wake     chan struct{}
	backoff  func(attempt int) time.Duration
}

func NewWorker(s Store, publish func(string, any), handlers map[api.OperationKind]Handler) *Worker {
	return &Worker{store: s, publish: publish, handlers: handlers, wake: make(chan struct{}, 1),
		backoff: func(n int) time.Duration { return time.Second << (n - 1) }}
}

// Wake starts pending work without waiting for the next poll.
func (w *Worker) Wake() {
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

// Run blocks until ctx is done and in-flight operations have finished.
func (w *Worker) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for range workers {
		wg.Go(func() {
			tick := time.NewTicker(time.Second)
			defer tick.Stop()
			for {
				for w.step(ctx) {
					w.Wake() // let another worker look for more
				}
				select {
				case <-ctx.Done():
					return
				case <-w.wake:
				case <-tick.C:
				}
			}
		})
	}
	wg.Wait()
}

// step runs one operation and reports whether there was one.
func (w *Worker) step(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	op, ok, err := w.store.ClaimOperation(ctx, lease)
	if err != nil || !ok {
		return false // PostgreSQL being down is reported by the health probe
	}
	w.publish("operation", op.Operation)
	log := slog.With("operation", op.Id, "kind", op.Kind, "attempt", op.Attempts)

	// Shutdown must not abandon work halfway, so handlers get their own deadline.
	opCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()
	h, known := w.handlers[op.Kind]
	if !known {
		err = apperr.Invalid("kind", "no handler for "+string(op.Kind))
	} else {
		err = h.Run(opCtx, op)
	}

	recordCtx, cancelRecord := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancelRecord()
	if err != nil && apperr.From(err).Code == apperr.CodeUnavailable && op.Attempts < maxAttempts {
		log.Warn("operation will be retried", "error", err)
		if err := w.store.RetryOperation(recordCtx, op, w.backoff(op.Attempts)); err != nil {
			log.Error("requeue operation", "error", err)
		}
		return true
	}

	var problem *api.Problem
	if err != nil {
		log.Error("operation failed", "error", err)
		p := apperr.From(err).Problem()
		problem = &p
		if h.Failed != nil {
			if ferr := h.Failed(recordCtx, op, err); ferr != nil {
				log.Error("operation failure hook", "error", ferr)
			}
		}
	}
	done, ok, err := w.store.FinishOperation(recordCtx, op, problem)
	switch {
	case err != nil:
		log.Error("record operation result", "error", err)
	case !ok:
		log.Warn("lost the lease; another worker owns this operation")
	default:
		w.publish("operation", done.Operation)
	}
	return true
}
