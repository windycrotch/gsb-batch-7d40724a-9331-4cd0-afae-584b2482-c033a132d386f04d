package handler

import (
	"net/http"
	"strconv"
	"strings"
	"time"

	"Library-Management-Backend/internal/models"
	"Library-Management-Backend/internal/response"
	"Library-Management-Backend/internal/service"
)

// idempotencyKeyHeader is the conventional request header a client can
// carry to make a retried borrow/return safe.
const idempotencyKeyHeader = "Idempotency-Key"

// idempotencyKey picks the client-supplied request identifier for a
// borrow/return. The Idempotency-Key header wins when present; otherwise
// the optional requestId body field is used (both optional — a request
// without one keeps the plain, non-idempotent behaviour). The value is
// trimmed and capped so a client can't bloat the ledger key column.
func idempotencyKey(r *http.Request, bodyKey string) string {
	key := strings.TrimSpace(r.Header.Get(idempotencyKeyHeader))
	if key == "" {
		key = strings.TrimSpace(bodyKey)
	}
	if len(key) > 255 {
		key = key[:255]
	}
	return key
}

// Borrow checks out a book. POST /api/v1/loans
func (h *Handler) Borrow(w http.ResponseWriter, r *http.Request) {
	var req BorrowRequest
	if err := decodeAndValidate(r, &req); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	period := time.Duration(req.LoanPeriodDays) * 24 * time.Hour
	loan, err := h.services.Loans.BorrowIdempotent(r.Context(), req.BookID, req.BorrowerID, period, idempotencyKey(r, req.RequestID))
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSONStatus(w, http.StatusCreated, requestID(r), loan)
}

// Return checks a book back in. POST /api/v1/loans/{id}/return
func (h *Handler) Return(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	// The return endpoint has no body to decode, so its identifier comes
	// from the header (or a ?requestId= query parameter for clients that
	// can't easily set headers).
	loan, err := h.services.Loans.ReturnIdempotent(r.Context(), id, idempotencyKey(r, r.URL.Query().Get("requestId")))
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSON(w, requestID(r), loan)
}

func (h *Handler) GetLoan(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	loan, err := h.services.Loans.Get(r.Context(), id)
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSON(w, requestID(r), loan)
}

func (h *Handler) ListLoans(w http.ResponseWriter, r *http.Request) {
	page, pageSize := pagination(r)
	q := r.URL.Query()

	var bookID, borrowerID int64
	if v := q.Get("bookId"); v != "" {
		bookID, _ = strconv.ParseInt(v, 10, 64)
	}
	if v := q.Get("borrowerId"); v != "" {
		borrowerID, _ = strconv.ParseInt(v, 10, 64)
	}

	result, err := h.services.Loans.List(r.Context(), service.LoanListParams{
		BookID:     bookID,
		BorrowerID: borrowerID,
		Status:     models.LoanStatus(q.Get("status")),
		Page:       page,
		PageSize:   pageSize,
	})
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSONPage(w, requestID(r), result.Items, response.Pagination{
		Page: result.Page, PageSize: result.PageSize, TotalItems: result.TotalItems, TotalPages: result.TotalPages,
	})
}
