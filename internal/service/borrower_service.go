package service

import (
	"context"
	"errors"

	"Library-Management-Backend/internal/apperror"
	"Library-Management-Backend/internal/models"
	"Library-Management-Backend/internal/repository"
)

type BorrowerService struct{ store *repository.Store }

func NewBorrowerService(store *repository.Store) *BorrowerService {
	return &BorrowerService{store: store}
}

func (s *BorrowerService) Create(ctx context.Context, b *models.Borrower) error {
	if err := s.store.Borrowers.Create(ctx, b); err != nil {
		return mapBorrowerError(err)
	}
	return nil
}

func (s *BorrowerService) Get(ctx context.Context, id int64) (*models.Borrower, error) {
	b, err := s.store.Borrowers.GetByID(ctx, id)
	if errors.Is(err, repository.ErrNotFound) {
		return nil, apperror.NotFound("borrower")
	}
	if err != nil {
		return nil, apperror.Internal(err)
	}
	return b, nil
}

func (s *BorrowerService) List(ctx context.Context, page, pageSize int) (Page[models.Borrower], error) {
	limit, offset, page, pageSize := normalizePage(page, pageSize)
	borrowers, total, err := s.store.Borrowers.List(ctx, limit, offset)
	if err != nil {
		return Page[models.Borrower]{}, apperror.Internal(err)
	}
	return newPage(borrowers, page, pageSize, total), nil
}

func (s *BorrowerService) Update(ctx context.Context, b *models.Borrower) error {
	if err := s.store.Borrowers.Update(ctx, b); err != nil {
		return mapBorrowerError(err)
	}
	return nil
}

func (s *BorrowerService) Delete(ctx context.Context, id int64) error {
	if err := s.store.Borrowers.Delete(ctx, id); err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return apperror.NotFound("borrower")
		}
		if repository.IsForeignKeyViolation(err) {
			return apperror.Conflict("borrower has loan history and cannot be deleted")
		}
		return apperror.Internal(err)
	}
	return nil
}

func mapBorrowerError(err error) error {
	switch {
	case errors.Is(err, repository.ErrNotFound):
		return apperror.NotFound("borrower")
	case errors.Is(err, repository.ErrDuplicateEmail):
		return apperror.Conflict(err.Error())
	default:
		return apperror.Internal(err)
	}
}
