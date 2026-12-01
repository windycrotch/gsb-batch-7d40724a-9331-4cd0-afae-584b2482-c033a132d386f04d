// Package service holds business logic: it validates cross-entity rules
// the repository layer can't (or shouldn't) know about, translates
// repository errors into apperror values the HTTP layer understands, and
// is the only layer that opens transactions spanning more than one
// repository call.
package service

import "Library-Management-Backend/internal/repository"

// Page is a generic paginated result every List method returns, so
// handlers have one shared shape to convert into the response envelope's
// pagination metadata regardless of entity type.
type Page[T any] struct {
	Items      []T
	Page       int
	PageSize   int
	TotalItems int
	TotalPages int
}

func newPage[T any](items []T, page, pageSize, total int) Page[T] {
	return Page[T]{
		Items:      items,
		Page:       page,
		PageSize:   pageSize,
		TotalItems: total,
		TotalPages: totalPages(total, pageSize),
	}
}

// Services bundles every service the HTTP layer depends on.
type Services struct {
	Authors   *AuthorService
	Books     *BookService
	Borrowers *BorrowerService
	Loans     *LoanService
}

func New(store *repository.Store) *Services {
	return &Services{
		Authors:   NewAuthorService(store),
		Books:     NewBookService(store),
		Borrowers: NewBorrowerService(store),
		Loans:     NewLoanService(store),
	}
}
