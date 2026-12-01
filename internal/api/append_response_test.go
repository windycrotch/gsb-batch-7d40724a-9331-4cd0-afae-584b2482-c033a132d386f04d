package api

import (
	stdjson "encoding/json"
	"errors"
	"net/http/httptest"
	"testing"

	"github.com/artie-labs/ducktape/api/pkg/ducktape"
)

func TestWriteAppendErrorStatusMapping(t *testing.T) {
	t.Run("not_committed failure", func(t *testing.T) {
		rec := httptest.NewRecorder()
		writeAppendError(rec, notCommitted(errors.New("boom")))

		if rec.Code != 500 {
			t.Fatalf("status = %d, want 500", rec.Code)
		}
		var resp ducktape.AppendResponse
		if err := stdjson.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if resp.Status != ducktape.AppendStatusNotCommitted || !resp.Retryable || resp.RowsAppended != 0 {
			t.Fatalf("unexpected body: %+v", resp)
		}
		if resp.Error == nil || *resp.Error != "boom" {
			t.Fatalf("error not propagated: %+v", resp)
		}
		if resp.RetryBoundary() != 0 {
			t.Fatalf("retry boundary must be 0, got %d", resp.RetryBoundary())
		}
	})

	t.Run("committed_partial failure carries the retry boundary", func(t *testing.T) {
		rec := httptest.NewRecorder()
		writeAppendError(rec, committedPartial(7, errors.New("delivery failed")))

		var resp ducktape.AppendResponse
		if err := stdjson.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if resp.Status != ducktape.AppendStatusCommittedPartial || !resp.Retryable {
			t.Fatalf("unexpected body: %+v", resp)
		}
		if resp.RowsAppended != 7 {
			t.Fatalf("committed rows = %d, want 7", resp.RowsAppended)
		}
		if resp.RetryBoundary() != 7 {
			t.Fatalf("retry boundary = %d, want 7", resp.RetryBoundary())
		}
	})

	t.Run("unclassified error defaults to not_committed", func(t *testing.T) {
		rec := httptest.NewRecorder()
		writeAppendError(rec, errors.New("plain error"))

		var resp ducktape.AppendResponse
		if err := stdjson.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
			t.Fatalf("decode: %v", err)
		}
		if resp.Status != ducktape.AppendStatusNotCommitted || !resp.Retryable {
			t.Fatalf("unexpected body: %+v", resp)
		}
	})
}

func TestAppendResponseCommittedHelper(t *testing.T) {
	if !(ducktape.AppendResponse{RowsAppended: 2, Status: ducktape.AppendStatusCommitted}).Committed() {
		t.Fatal("committed response should report Committed()=true")
	}
	// Legacy servers omit status; a body without an error is still treated as committed.
	if !(ducktape.AppendResponse{RowsAppended: 2}).Committed() {
		t.Fatal("legacy error-free response should report Committed()=true")
	}
	errMsg := "x"
	if (ducktape.AppendResponse{Status: ducktape.AppendStatusCommitted, Error: &errMsg}).Committed() {
		t.Fatal("a response carrying an error must not report committed")
	}
	if (ducktape.AppendResponse{Status: ducktape.AppendStatusNotCommitted, Error: &errMsg}).Committed() {
		t.Fatal("not_committed response must not report committed")
	}
}
