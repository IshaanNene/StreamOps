// Command generator is an internal service that produces synthetic orders.
// Only the control plane calls it; it is not published outside the network.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/IshaanNene/StreamOps/generator/internal/runs"
)

func main() {
	slog.SetDefault(slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "generator"))
	addr := env("STREAMOPS_GENERATOR_ADDR", ":8090")
	var err error
	if len(os.Args) > 1 && os.Args[1] == "healthcheck" {
		err = healthcheck(addr)
	} else {
		err = run(addr, strings.Split(env("STREAMOPS_KAFKA_BROKERS", "localhost:29092"), ","))
	}
	if err != nil {
		slog.Error("exit", "error", err)
		os.Exit(1)
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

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

func run(addr string, brokers []string) error {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	security, err := runs.Security(env("STREAMOPS_KAFKA_TLS", "") == "true", env("STREAMOPS_KAFKA_SASL_MECHANISM", ""),
		env("STREAMOPS_KAFKA_USERNAME", ""), env("STREAMOPS_KAFKA_PASSWORD", ""))
	if err != nil {
		return err
	}
	m := runs.NewManager(ctx, brokers, security...)
	srv := &http.Server{Addr: addr, Handler: routes(m), ReadHeaderTimeout: 5 * time.Second}
	failed := make(chan error, 1)
	go func() {
		slog.Info("listening", "addr", addr)
		failed <- srv.ListenAndServe()
	}()
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(shutdownCtx)
	m.Wait()
	return nil
}

func routes(m *runs.Manager) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	mux.HandleFunc("POST /runs", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			ID     string      `json:"id"`
			Seed   int64       `json:"seed"`
			Config runs.Config `json:"config"`
		}
		err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&body)
		if err == nil && body.ID == "" {
			err = errors.New("id is required")
		}
		if err == nil {
			err = body.Config.Validate()
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		s, err := m.Start(body.ID, body.Seed, body.Config)
		reply(w, s, err)
	})
	mux.HandleFunc("GET /runs/{id}", func(w http.ResponseWriter, r *http.Request) {
		s, ok := m.Get(r.PathValue("id"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		reply(w, s, nil)
	})
	mux.HandleFunc("POST /runs/{id}/stop", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		defer cancel()
		s, ok, err := m.Stop(ctx, r.PathValue("id"))
		if !ok {
			http.NotFound(w, r)
			return
		}
		reply(w, s, err)
	})
	return mux
}

func reply(w http.ResponseWriter, s runs.Status, err error) {
	if err != nil {
		http.Error(w, err.Error(), http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(s)
}
