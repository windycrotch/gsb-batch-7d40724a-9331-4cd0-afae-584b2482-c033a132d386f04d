package response

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"Library-Management-Backend/internal/apperror"
)

func TestJSON(t *testing.T) {
	rr := httptest.NewRecorder()
	JSON(rr, "req-1", map[string]string{"hello": "world"})

	if rr.Code != http.StatusOK {
		t.Errorf("expected 200, got %d", rr.Code)
	}
	if ct := rr.Header().Get("Content-Type"); ct != "application/json; charset=utf-8" {
		t.Errorf("unexpected Content-Type: %s", ct)
	}

	var body map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatalf("response is not valid JSON: %v", err)
	}
	meta, ok := body["meta"].(map[string]any)
	if !ok || meta["requestId"] != "req-1" {
		t.Errorf("expected meta.requestId = req-1, got %+v", body["meta"])
	}
}

func TestJSONStatus(t *testing.T) {
	rr := httptest.NewRecorder()
	JSONStatus(rr, http.StatusCreated, "req-2", map[string]int{"id": 1})
	if rr.Code != http.StatusCreated {
		t.Errorf("expected 201, got %d", rr.Code)
	}
}

func TestJSONPage(t *testing.T) {
	rr := httptest.NewRecorder()
	JSONPage(rr, "req-3", []int{1, 2, 3}, Pagination{Page: 1, PageSize: 20, TotalItems: 3, TotalPages: 1})

	var body struct {
		Meta struct {
			Pagination Pagination `json:"pagination"`
		} `json:"meta"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatalf("response is not valid JSON: %v", err)
	}
	if body.Meta.Pagination.TotalItems != 3 {
		t.Errorf("expected pagination.totalItems = 3, got %+v", body.Meta.Pagination)
	}
}

func TestError_AppError(t *testing.T) {
	rr := httptest.NewRecorder()
	Error(rr, "req-4", apperror.Validation("bad input", map[string]string{"name": "is required"}))

	if rr.Code != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", rr.Code)
	}
	var body struct {
		Error struct {
			Code    string            `json:"code"`
			Message string            `json:"message"`
			Fields  map[string]string `json:"fields"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatalf("response is not valid JSON: %v", err)
	}
	if body.Error.Code != "validation_error" || body.Error.Fields["name"] != "is required" {
		t.Errorf("unexpected error body: %+v", body.Error)
	}
}

func TestError_PlainErrorTreatedAsInternal(t *testing.T) {
	rr := httptest.NewRecorder()
	Error(rr, "req-5", errors.New("something broke"))

	if rr.Code != http.StatusInternalServerError {
		t.Errorf("expected 500 for a non-apperror error, got %d", rr.Code)
	}
	var body struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &body); err != nil {
		t.Fatalf("response is not valid JSON: %v", err)
	}
	if body.Error.Code != "internal_error" {
		t.Errorf("expected internal_error code, got %s", body.Error.Code)
	}
	if body.Error.Message == "something broke" {
		t.Error("the raw underlying error text must never be sent to the client")
	}
}
