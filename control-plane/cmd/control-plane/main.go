// Command control-plane serves the StreamOps API.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/assistant"
	"github.com/IshaanNene/StreamOps/control-plane/internal/config"
	"github.com/IshaanNene/StreamOps/control-plane/internal/flink"
	"github.com/IshaanNene/StreamOps/control-plane/internal/generators"
	"github.com/IshaanNene/StreamOps/control-plane/internal/kafka"
	"github.com/IshaanNene/StreamOps/control-plane/internal/monitor"
	"github.com/IshaanNene/StreamOps/control-plane/internal/ops"
	"github.com/IshaanNene/StreamOps/control-plane/internal/reconcile"
	"github.com/IshaanNene/StreamOps/control-plane/internal/recovery"
	"github.com/IshaanNene/StreamOps/control-plane/internal/server"
	"github.com/IshaanNene/StreamOps/control-plane/internal/sinkdb"
	"github.com/IshaanNene/StreamOps/control-plane/internal/store"
	"github.com/IshaanNene/StreamOps/control-plane/internal/stream"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "control-plane"))
	cfg := config.FromEnv()
	var err error
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		err = healthcheck(cfg.Addr)
	} else {
		err = run(cfg)
	}
	if err != nil {
		slog.Error("exit", "error", err)
		os.Exit(1)
	}
}

// healthcheck lets the container test itself; the image has no shell or curl.
func healthcheck(addr string) error {
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		return err
	}
	c := http.Client{Timeout: 2 * time.Second}
	resp, err := c.Get("http://127.0.0.1:" + port + "/healthz")
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNoContent {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}

func run(cfg config.Config) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	db, err := store.Open(cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer db.Close()
	security, err := kafka.Security(cfg.KafkaTLS, cfg.KafkaSASL, cfg.KafkaUser, cfg.KafkaPass)
	if err != nil {
		return err
	}
	kc, err := kafka.New(cfg.KafkaBrokers, security...)
	if err != nil {
		return err
	}
	defer kc.Close()

	hub := stream.NewHub()
	gc := generators.NewClient(cfg.GeneratorURL)
	gen := generators.New(db, gc, kc, hub.Publish)
	fc := flink.New(cfg.FlinkURL)
	rec := reconcile.New(db, fc, kc, hub.Publish)
	sink := sinkdb.New(cfg.SinkURL, cfg.SinkPassFile)
	collector := recovery.NewCollector(db, kc, hub.Publish)
	replayer := recovery.NewReplayer(db, kc, sink, collector, hub.Publish)
	rec.Blocked = collector.Blocked
	mon := monitor.New([]monitor.Probe{
		{Name: api.ControlPlane, Check: func(context.Context) (string, error) { return "", nil }},
		{Name: api.Postgres, Check: db.Ping},
		{Name: api.Kafka, Check: kc.Ping},
		{Name: api.Flink, Check: fc.Ping},
		{Name: api.Generator, Check: gc.Ping},
	}, kc.Sample, func(ctx context.Context, n int) ([]api.GeneratorRun, error) { return db.ListRuns(ctx, nil, n) }, hub.Publish)

	handlers := map[api.OperationKind]ops.Handler{api.TopicCreate: server.CreateTopicHandler(kc)}
	maps.Copy(handlers, gen.Handlers())
	maps.Copy(handlers, server.PipelineHandlers(rec))
	maps.Copy(handlers, server.ReplayHandlers(replayer))
	worker := ops.NewWorker(db, hub.Publish, handlers)

	chat, err := assistant.New(cfg.Assistant, assistant.Tools(mon.Overview, kc, func(ctx context.Context) ([]api.GeneratorRun, error) { return db.ListRuns(ctx, nil, 20) }, db.ListPipelines, db.FailureGroups))
	if err != nil {
		return err
	}

	s := &server.Server{Assistant: chat, Store: db, Kafka: kc, Generators: gen, Monitor: mon, Worker: worker, Hub: hub, Reconciler: rec, Flink: fc,
		Sink: sink, AllowedHosts: cfg.AllowedHosts}
	srv := &http.Server{Addr: cfg.Addr, Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}

	var wg sync.WaitGroup
	wg.Go(func() {
		if err := db.MigrateUntilReady(ctx); err != nil && ctx.Err() == nil {
			cancel(fmt.Errorf("migrate: %w", err))
		}
	})
	wg.Go(func() { mon.Run(ctx) })
	wg.Go(func() { worker.Run(ctx) })
	wg.Go(func() { gen.Follow(ctx) })
	wg.Go(func() { rec.Run(ctx) })
	wg.Go(func() { collector.Run(ctx) })
	wg.Go(func() { replayer.Run(ctx) })
	wg.Go(func() {
		slog.Info("listening", "addr", cfg.Addr)
		if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			cancel(err)
		}
	})

	<-ctx.Done()
	slog.Info("shutting down")
	hub.Close() // ends event streams, which would otherwise block Shutdown
	shutdownCtx, done := context.WithTimeout(context.Background(), 10*time.Second)
	defer done()
	_ = srv.Shutdown(shutdownCtx)
	wg.Wait()
	if cause := context.Cause(ctx); !errors.Is(cause, context.Canceled) {
		return cause
	}
	return nil
}
