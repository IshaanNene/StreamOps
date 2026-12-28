package stream

import (
	"sync"
	"testing"
)

func TestEverySubscriberGetsEveryEventInOrder(t *testing.T) {
	h := NewHub()
	a, stopA := h.Subscribe()
	b, stopB := h.Subscribe()
	defer stopA()
	defer stopB()
	for i := range 10 {
		h.Publish("n", i)
	}
	for _, ch := range []<-chan Event{a, b} {
		for i := range 10 {
			if e := <-ch; e.Name != "n" || string(e.Data) != string(rune('0'+i)) {
				t.Fatalf("event %d = %s %s", i, e.Name, e.Data)
			}
		}
	}
}

// Skipping events silently would leave a page showing an old state for ever.
func TestSlowSubscriberIsDisconnectedNotSkipped(t *testing.T) {
	h := NewHub()
	slow, stop := h.Subscribe()
	for i := range buffer + 1 {
		h.Publish("n", i)
	}
	n := 0
	for range slow { // ends only because the channel was closed
		n++
	}
	if n != buffer {
		t.Errorf("got %d events before the disconnect, want %d", n, buffer)
	}
	stop() // must not close the channel again
}

func TestClosedHub(t *testing.T) {
	h := NewHub()
	before, stop := h.Subscribe()
	h.Close()
	after, _ := h.Subscribe()
	for _, ch := range []<-chan Event{before, after} {
		if _, open := <-ch; open {
			t.Error("a closed hub sent an event")
		}
	}
	stop()
	h.Close()
	h.Publish("n", 1)
}

func TestUnencodableEventIsDropped(t *testing.T) {
	h := NewHub()
	ch, stop := h.Subscribe()
	h.Publish("bad", func() {})
	stop()
	if _, open := <-ch; open {
		t.Error("an event that cannot be encoded was sent")
	}
}

// Meaningful with -race: subscribers come and go while events are published.
func TestConcurrentUse(t *testing.T) {
	h := NewHub()
	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			for i := range 200 {
				_, stop := h.Subscribe()
				h.Publish("n", i)
				stop()
			}
		})
	}
	wg.Wait()
	if len(h.subs) != 0 {
		t.Errorf("%d subscribers leaked", len(h.subs))
	}
}
