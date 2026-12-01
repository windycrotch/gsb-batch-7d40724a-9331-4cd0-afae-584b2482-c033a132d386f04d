package handler

import (
	"net/http"

	"Library-Management-Backend/internal/models"
	"Library-Management-Backend/internal/response"
	"Library-Management-Backend/internal/service"
)

func (h *Handler) CreateBorrower(w http.ResponseWriter, r *http.Request) {
	var req CreateBorrowerRequest
	if err := decodeAndValidate(r, &req); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	borrower := &models.Borrower{Name: req.Name, Email: req.Email, Phone: req.Phone}
	if err := h.services.Borrowers.Create(r.Context(), borrower); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSONStatus(w, http.StatusCreated, requestID(r), borrower)
}

func (h *Handler) GetBorrower(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	borrower, err := h.services.Borrowers.Get(r.Context(), id)
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSON(w, requestID(r), borrower)
}

func (h *Handler) ListBorrowers(w http.ResponseWriter, r *http.Request) {
	page, pageSize := pagination(r)
	result, err := h.services.Borrowers.List(r.Context(), page, pageSize)
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSONPage(w, requestID(r), result.Items, response.Pagination{
		Page: result.Page, PageSize: result.PageSize, TotalItems: result.TotalItems, TotalPages: result.TotalPages,
	})
}

func (h *Handler) UpdateBorrower(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	var req UpdateBorrowerRequest
	if err := decodeAndValidate(r, &req); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	borrower := &models.Borrower{ID: id, Name: req.Name, Email: req.Email, Phone: req.Phone}
	if err := h.services.Borrowers.Update(r.Context(), borrower); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSON(w, requestID(r), borrower)
}

func (h *Handler) DeleteBorrower(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	if err := h.services.Borrowers.Delete(r.Context(), id); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ListBorrowerLoans returns a borrower's loan history (GET /api/v1/borrowers/{id}/loans).
func (h *Handler) ListBorrowerLoans(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	page, pageSize := pagination(r)
	result, err := h.services.Loans.List(r.Context(), service.LoanListParams{BorrowerID: id, Page: page, PageSize: pageSize})
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSONPage(w, requestID(r), result.Items, response.Pagination{
		Page: result.Page, PageSize: result.PageSize, TotalItems: result.TotalItems, TotalPages: result.TotalPages,
	})
}
