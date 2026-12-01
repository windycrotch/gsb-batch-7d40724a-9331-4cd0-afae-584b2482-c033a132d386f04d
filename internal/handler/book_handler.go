package handler

import (
	"net/http"
	"strconv"

	"Library-Management-Backend/internal/models"
	"Library-Management-Backend/internal/response"
	"Library-Management-Backend/internal/service"
)

func (h *Handler) CreateBook(w http.ResponseWriter, r *http.Request) {
	var req CreateBookRequest
	if err := decodeAndValidate(r, &req); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	book := &models.Book{
		ISBN: req.ISBN, Title: req.Title, AuthorID: req.AuthorID,
		Genre: req.Genre, PublishedYear: req.PublishedYear, TotalCopies: req.TotalCopies,
	}
	if err := h.services.Books.Create(r.Context(), book); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSONStatus(w, http.StatusCreated, requestID(r), book)
}

func (h *Handler) GetBook(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	book, err := h.services.Books.Get(r.Context(), id)
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSON(w, requestID(r), book)
}

func (h *Handler) ListBooks(w http.ResponseWriter, r *http.Request) {
	page, pageSize := pagination(r)
	q := r.URL.Query()

	var authorID int64
	if v := q.Get("authorId"); v != "" {
		authorID, _ = strconv.ParseInt(v, 10, 64)
	}

	result, err := h.services.Books.List(r.Context(), service.BookListParams{
		AuthorID:      authorID,
		Genre:         q.Get("genre"),
		AvailableOnly: q.Get("availableOnly") == "true",
		Page:          page,
		PageSize:      pageSize,
	})
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSONPage(w, requestID(r), result.Items, response.Pagination{
		Page: result.Page, PageSize: result.PageSize, TotalItems: result.TotalItems, TotalPages: result.TotalPages,
	})
}

func (h *Handler) UpdateBook(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	var req UpdateBookRequest
	if err := decodeAndValidate(r, &req); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	book := &models.Book{
		ID: id, ISBN: req.ISBN, Title: req.Title, AuthorID: req.AuthorID,
		Genre: req.Genre, PublishedYear: req.PublishedYear, TotalCopies: req.TotalCopies,
	}
	if err := h.services.Books.Update(r.Context(), book); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSON(w, requestID(r), book)
}

func (h *Handler) DeleteBook(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	if err := h.services.Books.Delete(r.Context(), id); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// ListBookLoans returns the loan history for one book (GET /api/v1/books/{id}/loans).
func (h *Handler) ListBookLoans(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	page, pageSize := pagination(r)
	result, err := h.services.Loans.List(r.Context(), service.LoanListParams{BookID: id, Page: page, PageSize: pageSize})
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSONPage(w, requestID(r), result.Items, response.Pagination{
		Page: result.Page, PageSize: result.PageSize, TotalItems: result.TotalItems, TotalPages: result.TotalPages,
	})
}
