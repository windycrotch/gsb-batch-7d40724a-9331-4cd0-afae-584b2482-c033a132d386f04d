// Package apperror defines a single typed error the whole application
// uses to carry an HTTP status and a stable machine-readable code
// alongside a human message — so a handler never has to guess what
// status code a service-layer error should map to.
package apperror

import (
	"errors"
	"fmt"
	"net/http"
)

type Code string

const (
	CodeNotFound     Code = "not_found"
	CodeValidation   Code = "validation_error"
	CodeConflict     Code = "conflict"
	CodeUnauthorized Code = "unauthorized"
	CodeForbidden    Code = "forbidden"
	CodeInternal     Code = "internal_error"
)

// Error is the one error type every layer above the repository should
// return. Wrap lower-level errors (sql.ErrNoRows, driver errors, etc.)
// into one of these at the boundary where they occur, so nothing below
// the HTTP layer needs to know about net/http status codes.
type Error struct {
	Code    Code
	Message string
	Fields  map[string]string // field -> problem, for validation errors
	err     error             // wrapped cause, not serialized
}

func (e *Error) Error() string {
	if e.err != nil {
		return fmt.Sprintf("%s: %s: %v", e.Code, e.Message, e.err)
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func (e *Error) Unwrap() error { return e.err }

// HTTPStatus maps the error's Code to the status the handler layer
// should write.
func (e *Error) HTTPStatus() int {
	switch e.Code {
	case CodeNotFound:
		return http.StatusNotFound
	case CodeValidation:
		return http.StatusBadRequest
	case CodeConflict:
		return http.StatusConflict
	case CodeUnauthorized:
		return http.StatusUnauthorized
	case CodeForbidden:
		return http.StatusForbidden
	default:
		return http.StatusInternalServerError
	}
}

func NotFound(resource string) *Error {
	return &Error{Code: CodeNotFound, Message: resource + " not found"}
}

func Validation(message string, fields map[string]string) *Error {
	return &Error{Code: CodeValidation, Message: message, Fields: fields}
}

func Conflict(message string) *Error {
	return &Error{Code: CodeConflict, Message: message}
}

func Unauthorized(message string) *Error {
	return &Error{Code: CodeUnauthorized, Message: message}
}

func Forbidden(message string) *Error {
	return &Error{Code: CodeForbidden, Message: message}
}

// Internal wraps an unexpected lower-level error (DB failure, etc.). The
// wrapped error's text is never sent to the client — only logged — so
// internal details (table names, driver errors) never leak in a response.
func Internal(err error) *Error {
	return &Error{Code: CodeInternal, Message: "internal server error", err: err}
}

// As is a small errors.As wrapper so callers don't need to import errors
// just to type-assert an *Error out of a wrapped chain.
func As(err error) (*Error, bool) {
	var appErr *Error
	ok := errors.As(err, &appErr)
	return appErr, ok
}
