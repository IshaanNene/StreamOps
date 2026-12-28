package main

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/IshaanNene/StreamOps/generator/internal/runs"
)

func TestRoutes(t *testing.T) {
	m := runs.NewManager(t.Context(), []string{"127.0.0.1:1"})
	h := routes(m)
	good := `{"id":"a","seed":1,"config":{"topic":"t","count":1,"rate_per_second":1}}`
	for _, x := range []struct {
		method, path, body string
		want               int
	}{
		{"GET", "/healthz", "", 204},
		{"GET", "/runs/a", "", 404},
		{"POST", "/runs/a/stop", "", 404},
		{"POST", "/runs", `{`, 400},
		{"POST", "/runs", strings.Replace(good, `"a"`, `""`, 1), 400},
		{"POST", "/runs", strings.Replace(good, `"count":1`, `"count":0`, 1), 400},
		{"POST", "/runs", strings.Replace(good, `"t"`, `""`, 1), 400},
		{"POST", "/runs", `{"id":"` + strings.Repeat("x", 1<<16) + `"}`, 400},
		{"DELETE", "/runs/a", "", 405},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(x.method, x.path, strings.NewReader(x.body)))
		if w.Code != x.want {
			t.Errorf("%s %s: status %d, want %d", x.method, x.path, w.Code, x.want)
		}
	}
}

func TestHealthcheck(t *testing.T) {
	healthy := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if healthy {
			w.WriteHeader(http.StatusNoContent)
		}
	}))
	defer srv.Close()
	_, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	if err := healthcheck(":" + port); err != nil {
		t.Error(err)
	}
	healthy = false
	if healthcheck(":"+port) == nil || healthcheck("no-port") == nil {
		t.Error("an unhealthy service passed")
	}
}
