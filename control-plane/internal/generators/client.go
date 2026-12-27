package generators

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
	"github.com/IshaanNene/StreamOps/control-plane/internal/apperr"
)

const service = "generator"

// errUnknownRun means the generator is up but has no memory of the run.
var errUnknownRun = errors.New("the generator does not know this run")

// status is the generator service's view of a run.
type status struct {
	State     api.GeneratorRunState `json:"state"`
	Produced  int64                 `json:"produced"`
	Malformed int64                 `json:"malformed"`
	Error     string                `json:"error"`
}

type startBody struct {
	ID     uuid.UUID           `json:"id"`
	Seed   int64               `json:"seed"`
	Config api.GeneratorConfig `json:"config"`
}

type Client struct {
	url  string
	http *http.Client
}

func NewClient(url string) *Client {
	return &Client{url: url, http: &http.Client{Timeout: 5 * time.Second}}
}

func (c *Client) Ping(ctx context.Context) (string, error) {
	return "", c.do(ctx, http.MethodGet, "/healthz", nil, nil)
}

// start is idempotent: the generator returns the existing run for a known ID.
func (c *Client) start(ctx context.Context, b startBody) (s status, err error) {
	return s, c.do(ctx, http.MethodPost, "/runs", b, &s)
}

func (c *Client) stop(ctx context.Context, id uuid.UUID) (s status, err error) {
	return s, c.do(ctx, http.MethodPost, "/runs/"+id.String()+"/stop", nil, &s)
}

func (c *Client) get(ctx context.Context, id uuid.UUID) (s status, err error) {
	return s, c.do(ctx, http.MethodGet, "/runs/"+id.String(), nil, &s)
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.url+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return apperr.Unavailable(service, err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if err != nil {
		return apperr.Unavailable(service, err)
	}
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return errUnknownRun
	case resp.StatusCode >= 500:
		return apperr.Unavailable(service, fmt.Errorf("status %d: %s", resp.StatusCode, data))
	case resp.StatusCode >= 400:
		return fmt.Errorf("generator rejected the request with status %d: %s", resp.StatusCode, data)
	}
	if out == nil {
		return nil
	}
	return json.Unmarshal(data, out)
}
