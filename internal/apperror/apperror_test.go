package apperror

import (
	"errors"
	"net/http"
	"testing"
)

func TestHTTPStatus(t *testing.T) {
	cases := []struct {
		code Code
		want int
	}{
		{CodeNotFound, http.StatusNotFound},
		{CodeValidation, http.StatusBadRequest},
		{CodeConflict, http.StatusConflict},
		{CodeUnauthorized, http.StatusUnauthorized},
		{CodeForbidden, http.StatusForbidden},
		{CodeInternal, http.StatusInternalServerError},
		{Code("unknown"), http.StatusInternalServerError},
	}
	for _, tc := range cases {
		e := &Error{Code: tc.code, Message: "x"}
		if got := e.HTTPStatus(); got != tc.want {
			t.Errorf("Code %s: HTTPStatus() = %d, want %d", tc.code, got, tc.want)
		}
	}
}

func TestConstructors(t *testing.T) {
	if e := NotFound("book"); e.Code != CodeNotFound || e.Message != "book not found" {
		t.Errorf("NotFound: unexpected %+v", e)
	}
	fields := map[string]string{"name": "is required"}
	if e := Validation("bad input", fields); e.Code != CodeValidation || e.Fields["name"] != "is required" {
		t.Errorf("Validation: unexpected %+v", e)
	}
	if e := Conflict("dup"); e.Code != CodeConflict {
		t.Errorf("Conflict: unexpected %+v", e)
	}
	if e := Unauthorized("no token"); e.Code != CodeUnauthorized {
		t.Errorf("Unauthorized: unexpected %+v", e)
	}
	if e := Forbidden("nope"); e.Code != CodeForbidden {
		t.Errorf("Forbidden: unexpected %+v", e)
	}
	cause := errors.New("db exploded")
	e := Internal(cause)
	if e.Code != CodeInternal {
		t.Errorf("Internal: unexpected code %+v", e)
	}
	if !errors.Is(e, cause) {
		t.Error("Internal error should unwrap to the original cause")
	}
	// The wrapped cause must never leak into the message clients see.
	if e.Message == cause.Error() {
		t.Error("Internal's client-facing Message must not equal the raw wrapped error text")
	}
}

func TestError_ErrorString(t *testing.T) {
	e := &Error{Code: CodeNotFound, Message: "book not found"}
	if got := e.Error(); got != "not_found: book not found" {
		t.Errorf("Error() = %q", got)
	}

	wrapped := Internal(errors.New("boom"))
	if got := wrapped.Error(); got == "" {
		t.Error("expected a non-empty error string for a wrapped internal error")
	}
}

func TestAs(t *testing.T) {
	appErr, ok := As(NotFound("book"))
	if !ok || appErr.Code != CodeNotFound {
		t.Errorf("As should extract the *Error, got ok=%v err=%+v", ok, appErr)
	}

	_, ok = As(errors.New("plain error"))
	if ok {
		t.Error("As should return false for a plain (non-apperror) error")
	}

	wrapped := errors.Join(errors.New("context"), NotFound("book"))
	appErr, ok = As(wrapped)
	if !ok || appErr.Code != CodeNotFound {
		t.Error("As should find an *Error wrapped inside a joined error chain")
	}
}
