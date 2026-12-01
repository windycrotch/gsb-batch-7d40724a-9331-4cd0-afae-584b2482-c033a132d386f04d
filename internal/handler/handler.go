// Package handler is the HTTP boundary: decode + validate the request,
// call exactly one service method, write the response envelope. No
// business logic lives here — that's what internal/service is for.
package handler

import (
	"database/sql"
	"time"

	"Library-Management-Backend/internal/auth"
	"Library-Management-Backend/internal/service"
)

type Handler struct {
	services      *service.Services
	authenticator *auth.Authenticator
	db            *sql.DB
	jwtSecret     string
	tokenTTL      time.Duration
	startedAt     time.Time
}

func New(services *service.Services, authenticator *auth.Authenticator, db *sql.DB, jwtSecret string, tokenTTL time.Duration) *Handler {
	return &Handler{
		services:      services,
		authenticator: authenticator,
		db:            db,
		jwtSecret:     jwtSecret,
		tokenTTL:      tokenTTL,
		startedAt:     time.Now(),
	}
}
