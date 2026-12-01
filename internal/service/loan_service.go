package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"

	"Library-Management-Backend/internal/apperror"
	"Library-Management-Backend/internal/models"
	"Library-Management-Backend/internal/repository"
)

type LoanService struct{ store *repository.Store }

func NewLoanService(store *repository.Store) *LoanService { return &LoanService{store: store} }

// DefaultLoanPeriod is used when a Borrow request doesn't specify one.
const DefaultLoanPeriod = 14 * 24 * time.Hour

// Idempotency operations. The pair (operation, client key) identifies one
// logical borrow or return, so a key can be reused safely across the two
// endpoints without the two ever colliding in the ledger.
const (
	idempotencyOpBorrow = "borrow"
	idempotencyOpReturn = "return"
)

// loanFingerprint hashes the request's semantic arguments. It lets the
// ledger reject a key that is replayed with *different* arguments (which
// would otherwise silently return some unrelated earlier result) instead
// of the request the caller actually meant.
func loanFingerprint(parts ...string) string {
	sum := sha256.Sum256([]byte(strings.Join(parts, "|")))
	return hex.EncodeToString(sum[:])
}

// recordableError reports whether a failed borrow/return is a deterministic
// business outcome that should be replayed verbatim on a retry with the same
// idempotency key. Internal (5xx) failures are not recorded: they may be
// transient, and re-checking later can legitimately succeed.
func recordableError(err error) bool {
	appErr, ok := apperror.As(err)
	if !ok {
		return false
	}
	switch appErr.Code {
	case apperror.CodeConflict, apperror.CodeNotFound:
		return true
	default:
		return false
	}
}

// replayLookup reads the ledger record for an already-seen key and turns it
// back into exactly the result the first request produced. A record that is
// still "pending" is only reachable if the first request hasn't committed
// yet; a short bounded wait covers that window before giving up with a
// conflict the client can retry.
func (s *LoanService) replayLookup(ctx context.Context, operation, key, fingerprint string) (*models.Loan, error) {
	var rec *repository.IdempotencyRecord
	var err error
	for attempt := 0; attempt < 20; attempt++ {
		rec, err = s.store.Idempotency.Get(ctx, operation, key)
		if err == nil && rec.Outcome != repository.IdempotencyPending {
			break
		}
		if err != nil && !errors.Is(err, repository.ErrNotFound) {
			return nil, apperror.Internal(err)
		}
		// Either no committed record yet or the first request is still in
		// flight: wait briefly and re-check.
		if attempt < 19 {
			select {
			case <-ctx.Done():
				return nil, apperror.Internal(ctx.Err())
			case <-time.After(5 * time.Millisecond):
			}
		}
	}
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, apperror.Conflict("a request with this idempotency key is still in progress; retry shortly")
		}
		return nil, apperror.Internal(err)
	}
	if rec.Outcome == repository.IdempotencyPending {
		return nil, apperror.Conflict("a request with this idempotency key is still in progress; retry shortly")
	}
	if rec.Fingerprint != fingerprint {
		return nil, apperror.Conflict("this idempotency key was already used for a different request")
	}

	switch rec.Outcome {
	case repository.IdempotencySuccess:
		if rec.LoanID == nil {
			return nil, apperror.Internal(errors.New("idempotency record has no loan id"))
		}
		loan, getErr := s.store.Loans.GetByID(ctx, *rec.LoanID)
		if getErr != nil {
			return nil, apperror.Internal(getErr)
		}
		return loan, nil
	case repository.IdempotencyFailure:
		// Reconstruct the same typed error the first attempt returned, so
		// the retry gets the same status code and message (409 if the
		// book had no copies, 404 if the loan never existed, ...).
		return nil, &apperror.Error{Code: apperror.Code(rec.ErrorCode), Message: rec.ErrorMessage}
	default:
		return nil, apperror.Conflict("a request with this idempotency key is still in progress; retry shortly")
	}
}

// Borrow checks out one copy of a book to a borrower. Decrementing the
// book's available_copies and inserting the Loan row happen in a single
// transaction: if either fails, neither is left committed — there's no
// window where a copy looks claimed but no loan record exists (or vice
// versa).
func (s *LoanService) Borrow(ctx context.Context, bookID, borrowerID int64, loanPeriod time.Duration) (*models.Loan, error) {
	return s.borrow(ctx, bookID, borrowerID, loanPeriod, "")
}

// BorrowIdempotent is Borrow with a client-supplied idempotency key. When
// the key is non-empty, the first submission performs the checkout and the
// outcome is recorded; every later submission with the same key returns
// that recorded outcome without touching the ledger again. Duplicate
// submissions therefore never decrement available_copies twice or create a
// second loan row.
func (s *LoanService) BorrowIdempotent(ctx context.Context, bookID, borrowerID int64, loanPeriod time.Duration, idempotencyKey string) (*models.Loan, error) {
	return s.borrow(ctx, bookID, borrowerID, loanPeriod, idempotencyKey)
}

func (s *LoanService) borrow(ctx context.Context, bookID, borrowerID int64, loanPeriod time.Duration, idempotencyKey string) (*models.Loan, error) {
	if loanPeriod <= 0 {
		loanPeriod = DefaultLoanPeriod
	}
	fingerprint := loanFingerprint(
		idempotencyOpBorrow,
		strconv.FormatInt(bookID, 10),
		strconv.FormatInt(borrowerID, 10),
		strconv.FormatInt(int64(loanPeriod), 10),
	)

	var (
		created     *models.Loan
		businessErr error
		duplicate   bool
	)
	err := s.store.WithinTx(ctx, func(tx *repository.Store) error {
		if idempotencyKey != "" {
			if claimErr := tx.Idempotency.Claim(ctx, idempotencyOpBorrow, idempotencyKey, fingerprint); claimErr != nil {
				if errors.Is(claimErr, repository.ErrDuplicateIdempotencyKey) {
					duplicate = true
					return claimErr // roll back; the committed result is replayed below
				}
				return apperror.Internal(claimErr)
			}
		}

		loan, err := createLoan(ctx, tx, bookID, borrowerID, loanPeriod)
		if err != nil {
			if idempotencyKey != "" && recordableError(err) {
				// No accounting change happened before this failure (the
				// copy decrement either claimed a copy or affected no
				// row), so it is safe to commit the ledger row alone and
				// surface the business error afterwards. That way a retry
				// with the same key gets the same failure instead of
				// suddenly succeeding.
				if recErr := recordFailure(ctx, tx, idempotencyOpBorrow, idempotencyKey, err); recErr != nil {
					return apperror.Internal(recErr)
				}
				businessErr = err
				return nil
			}
			return err
		}

		if idempotencyKey != "" {
			loanID := loan.ID
			if recErr := tx.Idempotency.Complete(ctx, idempotencyOpBorrow, idempotencyKey,
				repository.IdempotencySuccess, &loanID, "", ""); recErr != nil {
				return apperror.Internal(recErr)
			}
		}
		created = loan
		return nil
	})
	if duplicate {
		return s.replayLookup(ctx, idempotencyOpBorrow, idempotencyKey, fingerprint)
	}
	if err != nil {
		return nil, err
	}
	if businessErr != nil {
		return nil, businessErr
	}
	return created, nil
}

// createLoan is the actual checkout work, run inside the caller's
// transaction. It is split out so Borrow's idempotent and non-idempotent
// paths share exactly one implementation.
func createLoan(ctx context.Context, tx *repository.Store, bookID, borrowerID int64, loanPeriod time.Duration) (*models.Loan, error) {
	if _, err := tx.Books.GetByID(ctx, bookID); err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, apperror.NotFound("book")
		}
		return nil, apperror.Internal(err)
	}
	if _, err := tx.Borrowers.GetByID(ctx, borrowerID); err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, apperror.NotFound("borrower")
		}
		return nil, apperror.Internal(err)
	}

	if err := tx.Books.DecrementAvailable(ctx, bookID); err != nil {
		if errors.Is(err, repository.ErrNoCopiesAvailable) {
			return nil, apperror.Conflict("no copies of this book are currently available")
		}
		return nil, apperror.Internal(err)
	}

	now := time.Now().UTC()
	l := &models.Loan{
		BookID:     bookID,
		BorrowerID: borrowerID,
		BorrowedAt: now,
		DueAt:      now.Add(loanPeriod),
	}
	if err := tx.Loans.Create(ctx, l); err != nil {
		return nil, apperror.Internal(err)
	}

	// Re-read through the transaction so the returned Loan carries the
	// joined book title / borrower name, same shape as every other Loan
	// the API returns.
	joined, err := tx.Loans.GetByID(ctx, l.ID)
	if err != nil {
		return nil, apperror.Internal(err)
	}
	return joined, nil
}

// Return marks a loan as returned and releases its copy back to the
// catalog, atomically for the same reason Borrow is atomic.
func (s *LoanService) Return(ctx context.Context, loanID int64) (*models.Loan, error) {
	return s.returnLoan(ctx, loanID, "")
}

// ReturnIdempotent is Return with a client-supplied idempotency key. A
// duplicate submission of the same return returns the recorded first
// outcome instead of releasing a second copy, so available_copies can
// never be pushed past total_copies by a retry storm.
func (s *LoanService) ReturnIdempotent(ctx context.Context, loanID int64, idempotencyKey string) (*models.Loan, error) {
	return s.returnLoan(ctx, loanID, idempotencyKey)
}

func (s *LoanService) returnLoan(ctx context.Context, loanID int64, idempotencyKey string) (*models.Loan, error) {
	fingerprint := loanFingerprint(idempotencyOpReturn, strconv.FormatInt(loanID, 10))

	var (
		returned    *models.Loan
		businessErr error
		duplicate   bool
	)
	err := s.store.WithinTx(ctx, func(tx *repository.Store) error {
		if idempotencyKey != "" {
			if claimErr := tx.Idempotency.Claim(ctx, idempotencyOpReturn, idempotencyKey, fingerprint); claimErr != nil {
				if errors.Is(claimErr, repository.ErrDuplicateIdempotencyKey) {
					duplicate = true
					return claimErr
				}
				return apperror.Internal(claimErr)
			}
		}

		loan, err := markReturned(ctx, tx, loanID)
		if err != nil {
			if idempotencyKey != "" && recordableError(err) {
				if recErr := recordFailure(ctx, tx, idempotencyOpReturn, idempotencyKey, err); recErr != nil {
					return apperror.Internal(recErr)
				}
				businessErr = err
				return nil
			}
			return err
		}

		if idempotencyKey != "" {
			loanID := loan.ID
			if recErr := tx.Idempotency.Complete(ctx, idempotencyOpReturn, idempotencyKey,
				repository.IdempotencySuccess, &loanID, "", ""); recErr != nil {
				return apperror.Internal(recErr)
			}
		}
		returned = loan
		return nil
	})
	if duplicate {
		return s.replayLookup(ctx, idempotencyOpReturn, idempotencyKey, fingerprint)
	}
	if err != nil {
		return nil, err
	}
	if businessErr != nil {
		return nil, businessErr
	}
	return returned, nil
}

// markReturned is the actual check-in work, run inside the caller's
// transaction. MarkReturned's `WHERE returned_at IS NULL` is the race
// guard: two concurrent returns for the same loan produce exactly one row
// change, so the copy is released exactly once.
func markReturned(ctx context.Context, tx *repository.Store, loanID int64) (*models.Loan, error) {
	existing, err := tx.Loans.GetByID(ctx, loanID)
	if err != nil {
		if errors.Is(err, repository.ErrNotFound) {
			return nil, apperror.NotFound("loan")
		}
		return nil, apperror.Internal(err)
	}

	if err := tx.Loans.MarkReturned(ctx, loanID, time.Now().UTC()); err != nil {
		if errors.Is(err, repository.ErrAlreadyReturned) {
			return nil, apperror.Conflict("loan has already been returned")
		}
		if errors.Is(err, repository.ErrNotFound) {
			return nil, apperror.NotFound("loan")
		}
		return nil, apperror.Internal(err)
	}

	if err := tx.Books.IncrementAvailable(ctx, existing.BookID); err != nil {
		return nil, apperror.Internal(err)
	}

	joined, err := tx.Loans.GetByID(ctx, loanID)
	if err != nil {
		return nil, apperror.Internal(err)
	}
	return joined, nil
}

// recordFailure persists the outcome of a failed request. Called inside the
// same transaction as the claim, so committing the transaction stores only
// this ledger row (the failed request's accounting work was already rolled
// back / never applied).
func recordFailure(ctx context.Context, tx *repository.Store, operation, key string, err error) error {
	appErr, ok := apperror.As(err)
	if !ok {
		return err
	}
	return tx.Idempotency.Complete(ctx, operation, key, repository.IdempotencyFailure, nil, string(appErr.Code), appErr.Message)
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
