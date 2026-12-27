// Package stream fans events out to server-sent event subscribers.
package stream

import (
	"encoding/json"
	"log/slog"
	"sync"
)

type Event struct {
	Name string
	Data []byte
}

const buffer = 64

type Hub struct {
	mu     sync.Mutex
	subs   map[chan Event]struct{}
	closed bool
}

func NewHub() *Hub { return &Hub{subs: map[chan Event]struct{}{}} }

// Subscribe returns a channel that is closed when the hub shuts down or the
// subscriber falls behind. A dropped client reconnects and reloads, which is
// safer than silently skipping a state change.
func (h *Hub) Subscribe() (<-chan Event, func()) {
	ch := make(chan Event, buffer)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		close(ch)
		return ch, func() {}
	}
	h.subs[ch] = struct{}{}
	return ch, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.drop(ch)
	}
}

func (h *Hub) Publish(name string, v any) {
	data, err := json.Marshal(v)
	if err != nil {
		slog.Error("encode stream event", "event", name, "error", err)
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	for ch := range h.subs {
		select {
		case ch <- Event{Name: name, Data: data}:
		default:
			h.drop(ch)
		}
	}
}

func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.closed = true
	for ch := range h.subs {
		h.drop(ch)
	}
}

func (h *Hub) drop(ch chan Event) {
	if _, ok := h.subs[ch]; ok {
		delete(h.subs, ch)
		close(ch)
	}
}
