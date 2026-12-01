package handler

import (
	"net/http"

	"Library-Management-Backend/internal/apperror"
	"Library-Management-Backend/internal/auth"
	"Library-Management-Backend/internal/response"
)

// Login exchanges username/password for a JWT. POST /api/v1/auth/login
func (h *Handler) Login(w http.ResponseWriter, r *http.Request) {
	var req LoginRequest
	if err := decodeAndValidate(r, &req); err != nil {
		response.Error(w, requestID(r), err)
		return
	}

	if err := h.authenticator.Authenticate(req.Username, req.Password); err != nil {
		response.Error(w, requestID(r), apperror.Unauthorized("invalid username or password"))
		return
	}

	token, expiresAt, err := auth.IssueToken(h.jwtSecret, h.tokenTTL, req.Username)
	if err != nil {
		response.Error(w, requestID(r), apperror.Internal(err))
		return
	}

	response.JSON(w, requestID(r), map[string]any{
		"token":     token,
		"expiresAt": expiresAt,
		"username":  req.Username,
	})
}
