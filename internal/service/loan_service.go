package service

import (
	"context"
	"errors"
	"time"

	"Library-Management-Backend/internal/apperror"
	"Library-Management-Backend/internal/models"
	"Library-Management-Backend/internal/repository"
)

type LoanService struct{ store *repository.Store }

func NewLoanService(store *repository.Store) *LoanService { return &LoanService{store: store} }

// DefaultLoanPeriod is used when a Borrow request doesn't specify one.
const DefaultLoanPeriod = 14 * 24 * time.Hour

// Borrow checks out one copy of a book to a borrower. Decrementing the
// book's available_copies and inserting the Loan row happen in a single
// transaction: if either fails, neither is left committed — there's no
// window where a copy looks claimed but no loan record exists (or vice
// versa).
func (s *LoanService) Borrow(ctx context.Context, bookID, borrowerID int64, loanPeriod time.Duration) (*models.Loan, error) {
	if loanPeriod <= 0 {
		loanPeriod = DefaultLoanPeriod
	}

	var loan *models.Loan
	err := s.store.WithinTx(ctx, func(tx *repository.Store) error {
		if _, err := tx.Books.GetByID(ctx, bookID); err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				return apperror.NotFound("book")
			}
			return apperror.Internal(err)
		}
		if _, err := tx.Borrowers.GetByID(ctx, borrowerID); err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				return apperror.NotFound("borrower")
			}
			return apperror.Internal(err)
		}

		if err := tx.Books.DecrementAvailable(ctx, bookID); err != nil {
			if errors.Is(err, repository.ErrNoCopiesAvailable) {
				return apperror.Conflict("no copies of this book are currently available")
			}
			return apperror.Internal(err)
		}

		now := time.Now().UTC()
		l := &models.Loan{
			BookID:     bookID,
			BorrowerID: borrowerID,
			BorrowedAt: now,
			DueAt:      now.Add(loanPeriod),
		}
		if err := tx.Loans.Create(ctx, l); err != nil {
			return apperror.Internal(err)
		}

		// Re-read through the transaction so the returned Loan carries
		// the joined book title / borrower name, same shape as every
		// other Loan the API returns.
		joined, err := tx.Loans.GetByID(ctx, l.ID)
		if err != nil {
			return apperror.Internal(err)
		}
		loan = joined
		return nil
	})
	if err != nil {
		return nil, err
	}
	return loan, nil
}

// Return marks a loan as returned and releases its copy back to the
// catalog, atomically for the same reason Borrow is atomic.
func (s *LoanService) Return(ctx context.Context, loanID int64) (*models.Loan, error) {
	var loan *models.Loan
	err := s.store.WithinTx(ctx, func(tx *repository.Store) error {
		existing, err := tx.Loans.GetByID(ctx, loanID)
		if err != nil {
			if errors.Is(err, repository.ErrNotFound) {
				return apperror.NotFound("loan")
			}
			return apperror.Internal(err)
		}

		if err := tx.Loans.MarkReturned(ctx, loanID, time.Now().UTC()); err != nil {
			if errors.Is(err, repository.ErrAlreadyReturned) {
				return apperror.Conflict("loan has already been returned")
			}
			if errors.Is(err, repository.ErrNotFound) {
				return apperror.NotFound("loan")
			}
			return apperror.Internal(err)
		}

		if err := tx.Books.IncrementAvailable(ctx, existing.BookID); err != nil {
			return apperror.Internal(err)
		}

		joined, err := tx.Loans.GetByID(ctx, loanID)
		if err != nil {
			return apperror.Internal(err)
		}
		loan = joined
		return nil
	})
	if err != nil {
		return nil, err
	}
	return loan, nil
}

func (s *LoanService) Get(ctx context.Context, id int64) (*models.Loan, error) {
	l, err := s.store.Loans.GetByID(ctx, id)
	if errors.Is(err, repository.ErrNotFound) {
		return nil, apperror.NotFound("loan")
	}
	if err != nil {
		return nil, apperror.Internal(err)
	}
	return l, nil
}

type LoanListParams struct {
	BookID     int64
	BorrowerID int64
	Status     models.LoanStatus
	Page       int
	PageSize   int
}

func (s *LoanService) List(ctx context.Context, p LoanListParams) (Page[models.Loan], error) {
	limit, offset, page, pageSize := normalizePage(p.Page, p.PageSize)
	filter := repository.LoanFilter{BookID: p.BookID, BorrowerID: p.BorrowerID, Status: p.Status}
	loans, total, err := s.store.Loans.List(ctx, filter, limit, offset)
	if err != nil {
		return Page[models.Loan]{}, apperror.Internal(err)
	}
	return newPage(loans, page, pageSize, total), nil
}
