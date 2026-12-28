package apperr

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestUnknownErrorsDoNotLeak(t *testing.T) {
	secret := errors.New("db-7.internal refused the connection")
	p := From(secret).Problem()
	if p.Status != 500 || p.Code != CodeInternal || strings.Contains(*p.Detail, "db-7") {
		t.Errorf("problem = %+v", p)
	}
	if !errors.Is(From(secret), secret) {
		t.Error("the log lost the original error")
	}
}

func TestWrappedErrorsKeepTheirMeaning(t *testing.T) {
	p := From(fmt.Errorf("loading: %w", Invalid("limit", "too big"))).Problem()
	if p.Status != 400 || p.Code != CodeInvalid || *p.Field != "limit" || *p.Detail != "too big" || p.Service != nil {
		t.Errorf("problem = %+v", p)
	}
	u := Unavailable("kafka", errors.New("refused")).Problem()
	if u.Status != 503 || *u.Service != "kafka" || *u.Detail != "refused" {
		t.Errorf("problem = %+v", u)
	}
	if Unavailable("kafka", nil).Problem().Detail != nil {
		t.Error("a missing cause became an empty detail")
	}
}
