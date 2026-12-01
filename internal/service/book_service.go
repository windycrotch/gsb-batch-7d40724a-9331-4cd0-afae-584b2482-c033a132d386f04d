package service

import (
	"context"
	"errors"

	"Library-Management-Backend/internal/apperror"
	"Library-Management-Backend/internal/models"
	"Library-Management-Backend/internal/repository"
)

type BookService struct{ store *repository.Store }

func NewBookService(store *repository.Store) *BookService { return &BookService{store: store} }

func (s *BookService) Create(ctx context.Context, b *models.Book) error {
	if err := s.store.Books.Create(ctx, b); err != nil {
		return mapBookError(err)
	}
	return nil
}

func (s *BookService) Get(ctx context.Context, id int64) (*models.Book, error) {
	b, err := s.store.Books.GetByID(ctx, id)
	if errors.Is(err, repository.ErrNotFound) {
		return nil, apperror.NotFound("book")
	}
	if err != nil {
		return nil, apperror.Internal(err)
	}
	return b, nil
}

type BookListParams struct {
	AuthorID      int64
	Genre         string
	AvailableOnly bool
	Page          int
	PageSize      int
}

func (s *BookService) List(ctx context.Context, p BookListParams) (Page[models.Book], error) {
	limit, offset, page, pageSize := normalizePage(p.Page, p.PageSize)
	filter := repository.BookFilter{AuthorID: p.AuthorID, Genre: p.Genre, AvailableOnly: p.AvailableOnly}
	books, total, err := s.store.Books.List(ctx, filter, limit, offset)
	if err != nil {
		return Page[models.Book]{}, apperror.Internal(err)
	}
	return newPage(books, page, pageSize, total), nil
}

func (s *BookService) Update(ctx context.Context, b *models.Book) error {
	if err := s.store.Books.Update(ctx, b); err != nil {
		return mapBookError(err)
	}
	return nil
}

func (s *BookService) Delete(ctx context.Context, id int64) error {
	if err := s.store.Books.Delete(ctx, id); err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return apperror.NotFound("book")
		}
		if repository.IsForeignKeyViolation(err) {
			return apperror.Conflict("book has loan history and cannot be deleted")
		}
		return apperror.Internal(err)
	}
	return nil
}

func mapBookError(err error) error {
	switch {
	case errors.Is(err, repository.ErrNotFound):
		return apperror.Validation("author does not exist", map[string]string{"authorId": "must reference an existing author"})
	case errors.Is(err, repository.ErrDuplicateISBN):
		return apperror.Conflict(err.Error())
	case errors.Is(err, repository.ErrCopiesBelowOnLoan):
		return apperror.Conflict(err.Error())
	default:
		return apperror.Internal(err)
	}
}
