package handler

import (
	"net/http"
	"strconv"
	"time"

	"Library-Management-Backend/internal/models"
	"Library-Management-Backend/internal/response"
	"Library-Management-Backend/internal/service"
)

// Borrow checks out a book. POST /api/v1/loans
func (h *Handler) Borrow(w http.ResponseWriter, r *http.Request) {
	var req BorrowRequest
	if err := decodeAndValidate(r, &req); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	period := time.Duration(req.LoanPeriodDays) * 24 * time.Hour
	loan, err := h.services.Loans.Borrow(r.Context(), req.BookID, req.BorrowerID, period)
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
	loan, err := h.services.Loans.Return(r.Context(), id)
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
