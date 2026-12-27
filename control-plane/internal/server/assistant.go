package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"time"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
)

func (s *Server) GetAssistant(w http.ResponseWriter, r *http.Request) {
	reply(w, r, http.StatusOK, s.Assistant.Status(r.Context()), nil)
}

func (s *Server) AssistantChat(w http.ResponseWriter, r *http.Request) {
	var req api.ChatRequest
	if err := decode(w, r, &req); err != nil {
		fail(w, r, err)
		return
	}
	answer, err := s.Assistant.Reply(r.Context(), req)
	if err != nil {
		fail(w, r, err)
		return
	}

	h := w.Header()
	h.Set("Content-Type", "text/event-stream")
	h.Set("Cache-Control", "no-store, no-transform")
	h.Set("X-Accel-Buffering", "no")
	rc := http.NewResponseController(w)
	var mu sync.Mutex
	write := func(format string, args ...any) error {
		mu.Lock()
		defer mu.Unlock()
		_ = rc.SetWriteDeadline(time.Now().Add(10 * time.Second))
		if _, err := fmt.Fprintf(w, format, args...); err != nil {
			return err
		}
		return rc.Flush()
	}
	emit := func(event string, v any) error {
		b, err := json.Marshal(v)
		if err != nil {
			return err
		}
		return write("event: %s\ndata: %s\n\n", event, b)
	}

	// A local model can take a minute to load, so show the connection is alive.
	stop := make(chan struct{})
	var wg sync.WaitGroup
	defer func() { close(stop); wg.Wait() }()
	_ = write(": started\n\n")
	wg.Go(func() {
		t := time.NewTicker(10 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				_ = write(": waiting\n\n")
			}
		}
	})

	if err := answer(emit); err != nil {
		_ = emit("error", apperr.From(err).Problem())
		return
	}
	_ = emit("done", struct{}{})
}
