// Package response provides one consistent JSON envelope for every HTTP
// handler in the service — success and error alike — so API consumers
// never have to special-case response shape by endpoint.
package response

import (
	"encoding/json"
	"net/http"
	"time"

	"Library-Management-Backend/internal/apperror"
)

type Meta struct {
	RequestID string      `json:"requestId,omitempty"`
	Timestamp time.Time   `json:"timestamp"`
	Page      *Pagination `json:"pagination,omitempty"`
}

type Pagination struct {
	Page       int `json:"page"`
	PageSize   int `json:"pageSize"`
	TotalItems int `json:"totalItems"`
	TotalPages int `json:"totalPages"`
}

type envelope struct {
	Data any      `json:"data,omitempty"`
	Meta *Meta    `json:"meta,omitempty"`
	Err  *errBody `json:"error,omitempty"`
}

type errBody struct {
	Code    apperror.Code     `json:"code"`
	Message string            `json:"message"`
	Fields  map[string]string `json:"fields,omitempty"`
}

func write(w http.ResponseWriter, status int, env envelope) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(env)
}

// JSON writes a 200 success envelope.
func JSON(w http.ResponseWriter, requestID string, data any) {
	write(w, http.StatusOK, envelope{Data: data, Meta: &Meta{RequestID: requestID, Timestamp: time.Now().UTC()}})
}

// JSONStatus writes a success envelope with an explicit status (e.g. 201 Created).
func JSONStatus(w http.ResponseWriter, status int, requestID string, data any) {
	write(w, status, envelope{Data: data, Meta: &Meta{RequestID: requestID, Timestamp: time.Now().UTC()}})
}

// JSONPage writes a 200 success envelope carrying pagination metadata.
func JSONPage(w http.ResponseWriter, requestID string, data any, page Pagination) {
	write(w, http.StatusOK, envelope{Data: data, Meta: &Meta{RequestID: requestID, Timestamp: time.Now().UTC(), Page: &page}})
}

// Error writes an *apperror.Error using its mapped HTTP status. Any other
// error is treated as an unexpected internal error (never leaks details).
func Error(w http.ResponseWriter, requestID string, err error) {
	appErr, ok := apperror.As(err)
	if !ok {
		appErr = apperror.Internal(err)
	}
	write(w, appErr.HTTPStatus(), envelope{
		Err:  &errBody{Code: appErr.Code, Message: appErr.Message, Fields: appErr.Fields},
		Meta: &Meta{RequestID: requestID, Timestamp: time.Now().UTC()},
	})
}
