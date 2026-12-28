// Package apperr defines the errors that cross package boundaries and reach
// API clients as RFC 9457 problems.
package apperr

import (
	"errors"
	"net/http"

	"github.com/IshaanNene/StreamOps/control-plane/internal/api"
)

const (
	CodeInvalid     = "invalid_request"
	CodeNotFound    = "not_found"
	CodeForbidden   = "forbidden_origin"
	CodeIdempotency = "idempotency_conflict"
	CodeConflict    = "conflict"
	CodeStateLoss   = "state_loss"
	CodePipeline    = "invalid_pipeline"
	CodeBusy        = "busy"
	CodeUnavailable = "upstream_unavailable"
	CodeInternal    = "internal"
)

type Error struct {
	Status  int
	Code    string
	Title   string
	Detail  string
	Service string
	Field   string
	NodeID  string
	Issues  []api.PipelineIssue
	cause   error
}

func (e *Error) Error() string {
	if e.Detail != "" {
		return e.Title + ": " + e.Detail
	}
	return e.Title
}

func (e *Error) Unwrap() error { return e.cause }

func Invalid(field, detail string) *Error {
	return &Error{Status: http.StatusBadRequest, Code: CodeInvalid, Title: "Invalid request", Detail: detail, Field: field}
}

func NotFound(what string) *Error {
	return &Error{Status: http.StatusNotFound, Code: CodeNotFound, Title: what + " not found"}
}

func Conflict(detail string) *Error {
	return &Error{Status: http.StatusConflict, Code: CodeConflict, Title: "Conflict", Detail: detail}
}

func Forbidden(detail string) *Error {
	return &Error{Status: http.StatusForbidden, Code: CodeForbidden, Title: "Request origin not allowed", Detail: detail}
}

func Unavailable(service string, cause error) *Error {
	e := &Error{Status: http.StatusServiceUnavailable, Code: CodeUnavailable, Title: service + " is unavailable", Service: service, cause: cause}
	if cause != nil {
		e.Detail = cause.Error()
	}
	return e
}

// From returns err as an *Error. Anything unrecognised becomes an internal
// error whose detail is withheld; callers log the original.
func From(err error) *Error {
	var e *Error
	if errors.As(err, &e) {
		return e
	}
	return &Error{Status: http.StatusInternalServerError, Code: CodeInternal, Title: "Internal error", Detail: "See the control plane log.", cause: err}
}

func (e *Error) Problem() api.Problem {
	p := api.Problem{Title: e.Title, Status: e.Status, Code: e.Code}
	for dst, v := range map[**string]string{&p.Detail: e.Detail, &p.Service: e.Service, &p.Field: e.Field, &p.NodeId: e.NodeID} {
		if v != "" {
			*dst = &v
		}
	}
	if len(e.Issues) > 0 {
		p.Issues = &e.Issues
	}
	return p
}
