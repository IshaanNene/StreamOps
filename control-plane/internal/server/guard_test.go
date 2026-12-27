package server

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGuard(t *testing.T) {
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	h := Guard([]string{"localhost", "127.0.0.1", "::1", "control-plane"}, ok)
	json := "application/json"
	for _, c := range []struct {
		name, method, host, forwarded, origin, contentType string
		want                                               int
	}{
		{"read", "GET", "localhost:8080", "", "", "", 200},
		{"read by IPv6", "GET", "[::1]:8080", "", "", "", 200},
		{"through the console", "GET", "control-plane:8080", "localhost:3000", "", "", 200},
		{"DNS rebinding", "GET", "evil.example:8080", "", "", "", 403},
		{"DNS rebinding through the console", "GET", "control-plane:8080", "evil.example:3000", "", "", 403},
		{"command line write", "POST", "localhost:8080", "", "", json, 200},
		{"console write", "POST", "control-plane:8080", "localhost:3000", "http://localhost:3000", json + "; charset=utf-8", 200},
		{"write from another site", "POST", "localhost:8080", "", "https://evil.example", json, 403},
		{"write from another local port", "POST", "control-plane:8080", "localhost:3000", "http://localhost:5173", json, 403},
		{"write from a sandboxed page", "POST", "localhost:8080", "", "null", json, 403},
		{"form post", "POST", "localhost:8080", "", "", "text/plain", 400},
		{"write with no content type", "POST", "localhost:8080", "", "", "", 400},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := httptest.NewRequest(c.method, "/api/v1/overview", nil)
			r.Host = c.host
			for k, v := range map[string]string{"X-Forwarded-Host": c.forwarded, "Origin": c.origin, "Content-Type": c.contentType} {
				if v != "" {
					r.Header.Set(k, v)
				}
			}
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			if w.Code != c.want {
				t.Errorf("got %d, want %d: %s", w.Code, c.want, w.Body)
			}
		})
	}
}
