package handler

import (
	"net/http"

	"Library-Management-Backend/internal/config"
	"Library-Management-Backend/internal/middleware"
)

// NewRouter builds the full HTTP handler: routes (Go 1.22+ ServeMux
// method+pattern matching, e.g. "GET /api/v1/books/{id}") wrapped in the
// global middleware chain, with RequireAuth applied per-route only to
// the mutating (POST/PUT/DELETE) endpoints — every GET in this API is
// intentionally public, since the whole point is a browsable catalog.
func NewRouter(h *Handler, cfg *config.Config) http.Handler {
	mux := http.NewServeMux()
	authed := middleware.RequireAuth(cfg.Auth.JWTSecret)
	protect := func(f http.HandlerFunc) http.Handler { return authed(f) }

	// Health / auth
	mux.HandleFunc("GET /health", h.Health)
	mux.HandleFunc("GET /readiness", h.Readiness)
	mux.HandleFunc("POST /api/v1/auth/login", h.Login)

	// Authors
	mux.HandleFunc("GET /api/v1/authors", h.ListAuthors)
	mux.HandleFunc("GET /api/v1/authors/{id}", h.GetAuthor)
	mux.Handle("POST /api/v1/authors", protect(h.CreateAuthor))
	mux.Handle("PUT /api/v1/authors/{id}", protect(h.UpdateAuthor))
	mux.Handle("DELETE /api/v1/authors/{id}", protect(h.DeleteAuthor))

	// Books
	mux.HandleFunc("GET /api/v1/books", h.ListBooks)
	mux.HandleFunc("GET /api/v1/books/{id}", h.GetBook)
	mux.HandleFunc("GET /api/v1/books/{id}/loans", h.ListBookLoans)
	mux.Handle("POST /api/v1/books", protect(h.CreateBook))
	mux.Handle("PUT /api/v1/books/{id}", protect(h.UpdateBook))
	mux.Handle("DELETE /api/v1/books/{id}", protect(h.DeleteBook))

	// Borrowers
	mux.HandleFunc("GET /api/v1/borrowers", h.ListBorrowers)
	mux.HandleFunc("GET /api/v1/borrowers/{id}", h.GetBorrower)
	mux.HandleFunc("GET /api/v1/borrowers/{id}/loans", h.ListBorrowerLoans)
	mux.Handle("POST /api/v1/borrowers", protect(h.CreateBorrower))
	mux.Handle("PUT /api/v1/borrowers/{id}", protect(h.UpdateBorrower))
	mux.Handle("DELETE /api/v1/borrowers/{id}", protect(h.DeleteBorrower))

	// Loans (borrow/return)
	mux.HandleFunc("GET /api/v1/loans", h.ListLoans)
	mux.HandleFunc("GET /api/v1/loans/{id}", h.GetLoan)
	mux.Handle("POST /api/v1/loans", protect(h.Borrow))
	mux.Handle("POST /api/v1/loans/{id}/return", protect(h.Return))

	rateLimiter := middleware.NewRateLimiter(cfg.Security.RateLimitRequests, cfg.Security.RateLimitWindow)

	chain := middleware.Chain(
		middleware.RequestID,
		middleware.Logging,
		middleware.Recovery,
		middleware.CORS(cfg.Security.AllowedOrigins),
		rateLimiter.Middleware,
		middleware.MaxBodySize(cfg.Security.MaxBodySizeBytes),
	)
	return chain(mux)
}
