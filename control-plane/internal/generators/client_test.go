package generators

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/google/uuid"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
)

// The status decides whether an operation is retried, so each one matters.
func TestAnswersFromTheGenerator(t *testing.T) {
	for _, x := range []struct {
		name  string
		code  int
		body  string
		check func(status, error) bool
	}{
		{"a run", 200, `{"state":"running","produced":7,"malformed":1}`, func(s status, err error) bool {
			return err == nil && s.State == api.GeneratorRunStateRunning && s.Produced == 7 && s.Malformed == 1
		}},
		{"forgotten run", 404, "", func(_ status, err error) bool { return errors.Is(err, errUnknownRun) }},
		{"busy generator", 503, "x", func(_ status, err error) bool { return apperr.From(err).Code == apperr.CodeUnavailable }},
		{"bad request", 400, "x", func(_ status, err error) bool { return apperr.From(err).Code == apperr.CodeInternal }},
		{"broken answer", 200, `{"state":`, func(_ status, err error) bool { return err != nil }},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(x.code)
			_, _ = w.Write([]byte(x.body))
		}))
		if s, err := NewClient(srv.URL).get(t.Context(), uuid.New()); !x.check(s, err) {
			t.Errorf("%s: status = %+v, err = %v", x.name, s, err)
		}
		srv.Close()
	}
}

func TestGeneratorIsDown(t *testing.T) {
	srv := httptest.NewServer(nil)
	srv.Close()
	if _, err := NewClient(srv.URL).Ping(t.Context()); apperr.From(err).Code != apperr.CodeUnavailable || apperr.From(err).Service != "generator" {
		t.Errorf("err = %v", err)
	}
}
