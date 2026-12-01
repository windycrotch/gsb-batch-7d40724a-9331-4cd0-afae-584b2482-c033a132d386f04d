package handler

import (
	"net/http"

	"Library-Management-Backend/internal/models"
	"Library-Management-Backend/internal/response"
)

func (h *Handler) CreateAuthor(w http.ResponseWriter, r *http.Request) {
	var req CreateAuthorRequest
	if err := decodeAndValidate(r, &req); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	author := &models.Author{Name: req.Name, Bio: req.Bio}
	if err := h.services.Authors.Create(r.Context(), author); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSONStatus(w, http.StatusCreated, requestID(r), author)
}

func (h *Handler) GetAuthor(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	author, err := h.services.Authors.Get(r.Context(), id)
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSON(w, requestID(r), author)
}

func (h *Handler) ListAuthors(w http.ResponseWriter, r *http.Request) {
	page, pageSize := pagination(r)
	result, err := h.services.Authors.List(r.Context(), page, pageSize)
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSONPage(w, requestID(r), result.Items, response.Pagination{
		Page: result.Page, PageSize: result.PageSize, TotalItems: result.TotalItems, TotalPages: result.TotalPages,
	})
}

func (h *Handler) UpdateAuthor(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	var req UpdateAuthorRequest
	if err := decodeAndValidate(r, &req); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	author := &models.Author{ID: id, Name: req.Name, Bio: req.Bio}
	if err := h.services.Authors.Update(r.Context(), author); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	response.JSON(w, requestID(r), author)
}

func (h *Handler) DeleteAuthor(w http.ResponseWriter, r *http.Request) {
	id, err := pathID(r, "id")
	if err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	if err := h.services.Authors.Delete(r.Context(), id); err != nil {
		response.Error(w, requestID(r), err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}
