package service

import (
	"context"
	"testing"
	"time"

	"Library-Management-Backend/internal/apperror"
	"Library-Management-Backend/internal/models"
	"Library-Management-Backend/internal/repository"
)

func newTestServices(t *testing.T) (*Services, *repository.Store) {
	t.Helper()
	db, err := repository.Open(context.Background(), ":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	store := repository.NewStore(db)
	return New(store), store
}

func seedBookAndBorrower(t *testing.T, svc *Services, totalCopies int) (bookID, borrowerID int64) {
	t.Helper()
	ctx := context.Background()

	author := &models.Author{Name: "Test Author"}
	if err := svc.Authors.Create(ctx, author); err != nil {
		t.Fatalf("create author: %v", err)
	}
	book := &models.Book{Title: "Test Book", AuthorID: author.ID, TotalCopies: totalCopies}
	if err := svc.Books.Create(ctx, book); err != nil {
		t.Fatalf("create book: %v", err)
	}
	borrower := &models.Borrower{Name: "Test Borrower", Email: "borrower@example.com"}
	if err := svc.Borrowers.Create(ctx, borrower); err != nil {
		t.Fatalf("create borrower: %v", err)
	}
	return book.ID, borrower.ID
}

func TestLoanService_BorrowAndReturn(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 1)

	loan, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0)
	if err != nil {
		t.Fatalf("Borrow failed: %v", err)
	}
	if loan.Status(time.Now().UTC()) != models.LoanStatusActive {
		t.Errorf("expected active loan, got %s", loan.Status(time.Now().UTC()))
	}
	wantDue := loan.BorrowedAt.Add(DefaultLoanPeriod)
	if !loan.DueAt.Equal(wantDue) {
		t.Errorf("expected default 14-day due date %v, got %v", wantDue, loan.DueAt)
	}

	book, err := svc.Books.Get(ctx, bookID)
	if err != nil {
		t.Fatalf("get book: %v", err)
	}
	if book.AvailableCopies != 0 {
		t.Errorf("expected 0 available copies after borrowing the only copy, got %d", book.AvailableCopies)
	}

	returned, err := svc.Loans.Return(ctx, loan.ID)
	if err != nil {
		t.Fatalf("Return failed: %v", err)
	}
	if returned.Status(time.Now().UTC()) != models.LoanStatusReturned {
		t.Errorf("expected returned status, got %s", returned.Status(time.Now().UTC()))
	}

	book, err = svc.Books.Get(ctx, bookID)
	if err != nil {
		t.Fatalf("get book: %v", err)
	}
	if book.AvailableCopies != 1 {
		t.Errorf("expected available copies restored to 1 after return, got %d", book.AvailableCopies)
	}
}

func TestLoanService_Borrow_NoCopiesAvailable(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 1)

	if _, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0); err != nil {
		t.Fatalf("first borrow should succeed: %v", err)
	}

	_, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeConflict {
		t.Fatalf("expected a conflict apperror for the second borrow with no copies left, got %v", err)
	}

	// The failed borrow must not have left a half-committed state: the
	// book's available_copies must still read exactly 0, not -1.
	book, err := svc.Books.Get(ctx, bookID)
	if err != nil {
		t.Fatalf("get book: %v", err)
	}
	if book.AvailableCopies != 0 {
		t.Errorf("expected available copies to remain 0 (not go negative), got %d", book.AvailableCopies)
	}
}

func TestLoanService_Borrow_NonexistentBookOrBorrower(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	_, borrowerID := seedBookAndBorrower(t, svc, 1)

	_, err := svc.Loans.Borrow(ctx, 9999, borrowerID, 0)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeNotFound {
		t.Errorf("expected not-found apperror for nonexistent book, got %v", err)
	}
}

func TestLoanService_Return_AlreadyReturned(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 1)

	loan, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0)
	if err != nil {
		t.Fatalf("borrow failed: %v", err)
	}
	if _, err := svc.Loans.Return(ctx, loan.ID); err != nil {
		t.Fatalf("first return failed: %v", err)
	}

	_, err = svc.Loans.Return(ctx, loan.ID)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeConflict {
		t.Errorf("expected conflict apperror on double-return, got %v", err)
	}
}

func TestLoanService_Get(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 1)

	loan, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0)
	if err != nil {
		t.Fatalf("borrow failed: %v", err)
	}

	got, err := svc.Loans.Get(ctx, loan.ID)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if got.ID != loan.ID {
		t.Errorf("expected loan %d, got %+v", loan.ID, got)
	}
}

func TestLoanService_Get_NotFound(t *testing.T) {
	svc, _ := newTestServices(t)
	_, err := svc.Loans.Get(context.Background(), 9999)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeNotFound {
		t.Errorf("expected a not-found apperror, got %v", err)
	}
}

func TestLoanService_OverdueStatus(t *testing.T) {
	svc, store := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 1)

	// Borrow's loanPeriod<=0 guard means "use the default period" — it
	// can't be used to backdate a due date, so seed an already-overdue
	// loan directly through the repository (below the service's sane-
	// input policy) to exercise the List(Status: overdue) filter itself.
	l := &models.Loan{BookID: bookID, BorrowerID: borrowerID, BorrowedAt: time.Now().UTC().Add(-48 * time.Hour), DueAt: time.Now().UTC().Add(-time.Hour)}
	if err := store.Loans.Create(ctx, l); err != nil {
		t.Fatalf("seed overdue loan: %v", err)
	}
	if err := store.Books.DecrementAvailable(ctx, bookID); err != nil {
		t.Fatalf("decrement available copies: %v", err)
	}

	if got := l.Status(time.Now().UTC()); got != models.LoanStatusOverdue {
		t.Errorf("expected overdue status for a past-due loan, got %s", got)
	}

	page, err := svc.Loans.List(ctx, LoanListParams{Status: models.LoanStatusOverdue})
	if err != nil {
		t.Fatalf("list overdue loans: %v", err)
	}
	if page.TotalItems != 1 || page.Items[0].ID != l.ID {
		t.Errorf("expected the overdue-filtered list to contain exactly this loan, got %+v", page)
	}

	activePage, err := svc.Loans.List(ctx, LoanListParams{Status: models.LoanStatusActive})
	if err != nil {
		t.Fatalf("list active loans: %v", err)
	}
	if activePage.TotalItems != 0 {
		t.Errorf("expected 0 active (non-overdue) loans, got %d", activePage.TotalItems)
	}
}

// TestLoanService_BorrowIdempotent_ReplaysSameLoan exercises the service
// API directly (below HTTP): a repeated BorrowIdempotent with one key
// returns the same loan and only decrements the copy once.
func TestLoanService_BorrowIdempotent_ReplaysSameLoan(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 2)

	first, err := svc.Loans.BorrowIdempotent(ctx, bookID, borrowerID, 0, "svc-key")
	if err != nil {
		t.Fatalf("first idempotent borrow: %v", err)
	}
	second, err := svc.Loans.BorrowIdempotent(ctx, bookID, borrowerID, 0, "svc-key")
	if err != nil {
		t.Fatalf("replay idempotent borrow: %v", err)
	}
	if first.ID != second.ID {
		t.Errorf("expected the replay to return loan %d, got %d", first.ID, second.ID)
	}

	book, err := svc.Books.Get(ctx, bookID)
	if err != nil {
		t.Fatalf("get book: %v", err)
	}
	if book.AvailableCopies != 1 {
		t.Errorf("expected exactly one copy claimed after a replayed borrow, got available=%d", book.AvailableCopies)
	}

	if _, err := svc.Loans.BorrowIdempotent(ctx, bookID, borrowerID, 0, "svc-key-2"); err != nil {
		t.Fatalf("a distinct key must be a distinct borrow: %v", err)
	}
	book, _ = svc.Books.Get(ctx, bookID)
	if book.AvailableCopies != 0 {
		t.Errorf("expected both copies claimed by distinct-key borrows, got available=%d", book.AvailableCopies)
	}
}

// TestLoanService_ReturnIdempotent_ReplaysSameResult mirrors the borrow
// case for returns.
func TestLoanService_ReturnIdempotent_ReplaysSameResult(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 1)

	loan, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0)
	if err != nil {
		t.Fatalf("borrow: %v", err)
	}

	first, err := svc.Loans.ReturnIdempotent(ctx, loan.ID, "svc-return-key")
	if err != nil {
		t.Fatalf("first idempotent return: %v", err)
	}
	if first.ReturnedAt == nil {
		t.Fatal("expected the loan to be marked returned")
	}
	second, err := svc.Loans.ReturnIdempotent(ctx, loan.ID, "svc-return-key")
	if err != nil {
		t.Fatalf("replay idempotent return: %v", err)
	}
	if second.ID != first.ID || second.ReturnedAt == nil {
		t.Errorf("expected the replay to return the same returned loan, got %+v", second)
	}

	book, _ := svc.Books.Get(ctx, bookID)
	if book.AvailableCopies != book.TotalCopies {
		t.Errorf("expected the copy credited exactly once, got available=%d of %d", book.AvailableCopies, book.TotalCopies)
	}
}

// TestLoanService_ReturnIdempotent_RecordsConflict confirms a same-key
// return that legitimately fails (already returned) replays the conflict
// rather than succeeding.
func TestLoanService_ReturnIdempotent_RecordsConflict(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 1)

	loan, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0)
	if err != nil {
		t.Fatalf("borrow: %v", err)
	}
	// Return it without an key first.
	if _, err := svc.Loans.Return(ctx, loan.ID); err != nil {
		t.Fatalf("first return: %v", err)
	}
	// Now a keyed return sees an already-returned loan: recorded 409.
	_, err = svc.Loans.ReturnIdempotent(ctx, loan.ID, "late-return-key")
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeConflict {
		t.Fatalf("expected a conflict recording the already-returned state, got %v", err)
	}
	// Replaying must give the same conflict, not a success.
	_, err = svc.Loans.ReturnIdempotent(ctx, loan.ID, "late-return-key")
	appErr, ok = apperror.As(err)
	if !ok || appErr.Code != apperror.CodeConflict {
		t.Errorf("expected the recorded conflict to replay, got %v", err)
	}
}
