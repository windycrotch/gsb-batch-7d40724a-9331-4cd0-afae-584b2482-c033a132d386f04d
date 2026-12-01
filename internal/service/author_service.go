package service

import (
	"context"
	"errors"

	"Library-Management-Backend/internal/apperror"
	"Library-Management-Backend/internal/models"
	"Library-Management-Backend/internal/repository"
)

type AuthorService struct{ store *repository.Store }

func NewAuthorService(store *repository.Store) *AuthorService { return &AuthorService{store: store} }

func (s *AuthorService) Create(ctx context.Context, a *models.Author) error {
	if err := s.store.Authors.Create(ctx, a); err != nil {
		return apperror.Internal(err)
	}
	return nil
}

func (s *AuthorService) Get(ctx context.Context, id int64) (*models.Author, error) {
	a, err := s.store.Authors.GetByID(ctx, id)
	if errors.Is(err, repository.ErrNotFound) {
		return nil, apperror.NotFound("author")
	}
	if err != nil {
		return nil, apperror.Internal(err)
	}
	return a, nil
}

func (s *AuthorService) List(ctx context.Context, page, pageSize int) (Page[models.Author], error) {
	limit, offset, page, pageSize := normalizePage(page, pageSize)
	authors, total, err := s.store.Authors.List(ctx, limit, offset)
	if err != nil {
		return Page[models.Author]{}, apperror.Internal(err)
	}
	return newPage(authors, page, pageSize, total), nil
}

func (s *AuthorService) Update(ctx context.Context, a *models.Author) error {
	if err := s.store.Authors.Update(ctx, a); err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return apperror.NotFound("author")
		}
		return apperror.Internal(err)
	}
	return nil
}

func (s *AuthorService) Delete(ctx context.Context, id int64) error {
	if err := s.store.Authors.Delete(ctx, id); err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return apperror.NotFound("author")
		}
		if repository.IsForeignKeyViolation(err) {
			return apperror.Conflict("author has books in the catalog and cannot be deleted")
		}
		return apperror.Internal(err)
	}
	return nil
}
