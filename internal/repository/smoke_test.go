package repository

import (
	"context"
	"errors"
	"testing"
	"time"

	"Library-Management-Backend/internal/models"
)

// TestRepositories_Smoke is a fast end-to-end sanity check across every
// repository against a real (in-memory) SQLite connection, written while
// building the layer to catch integration bugs (join column order, FK
// enforcement, unique constraints) before the service layer is built on
// top of it. internal/service's tests cover business rules in depth;
// this just proves the SQL itself is correct.
func TestRepositories_Smoke(t *testing.T) {
	db, err := Open(context.Background(), ":memory:")
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = db.Close() }()
	store := NewStore(db)
	ctx := context.Background()

	author := &models.Author{Name: "Ursula K. Le Guin", Bio: "Sci-fi author"}
	if err := store.Authors.Create(ctx, author); err != nil {
		t.Fatalf("create author: %v", err)
	}
	if author.ID == 0 {
		t.Fatal("expected a generated author ID")
	}

	book := &models.Book{ISBN: "978-0-441-47812-5", Title: "The Left Hand of Darkness", AuthorID: author.ID, TotalCopies: 2}
	if err := store.Books.Create(ctx, book); err != nil {
		t.Fatalf("create book: %v", err)
	}
	if book.AvailableCopies != 2 {
		t.Fatalf("expected available_copies to seed from total_copies=2, got %d", book.AvailableCopies)
	}

	got, err := store.Books.GetByID(ctx, book.ID)
	if err != nil {
		t.Fatalf("get book: %v", err)
	}
	if got.AuthorName != author.Name {
		t.Errorf("expected joined author name %q, got %q", author.Name, got.AuthorName)
	}

	// Duplicate ISBN must be rejected.
	dup := &models.Book{ISBN: book.ISBN, Title: "Dup", AuthorID: author.ID, TotalCopies: 1}
	if err := store.Books.Create(ctx, dup); err != ErrDuplicateISBN {
		t.Errorf("expected ErrDuplicateISBN, got %v", err)
	}

	// Unknown author FK must be rejected.
	badAuthor := &models.Book{ISBN: "unique-1", Title: "Orphan", AuthorID: 9999, TotalCopies: 1}
	if err := store.Books.Create(ctx, badAuthor); err == nil {
		t.Error("expected an error creating a book with a nonexistent author")
	}

	borrower := &models.Borrower{Name: "Alice", Email: "alice@example.com"}
	if err := store.Borrowers.Create(ctx, borrower); err != nil {
		t.Fatalf("create borrower: %v", err)
	}

	dupBorrower := &models.Borrower{Name: "Alice Again", Email: borrower.Email}
	if err := store.Borrowers.Create(ctx, dupBorrower); err != ErrDuplicateEmail {
		t.Errorf("expected ErrDuplicateEmail, got %v", err)
	}

	// Borrow both copies via two loans; a third must fail with ErrNoCopiesAvailable.
	for i := 0; i < 2; i++ {
		if err := store.Books.DecrementAvailable(ctx, book.ID); err != nil {
			t.Fatalf("decrement available copies (%d): %v", i, err)
		}
	}
	if err := store.Books.DecrementAvailable(ctx, book.ID); err != ErrNoCopiesAvailable {
		t.Errorf("expected ErrNoCopiesAvailable on the third borrow, got %v", err)
	}

	loan := &models.Loan{BookID: book.ID, BorrowerID: borrower.ID, BorrowedAt: time.Now().UTC(), DueAt: time.Now().UTC().Add(14 * 24 * time.Hour)}
	if err := store.Loans.Create(ctx, loan); err != nil {
		t.Fatalf("create loan: %v", err)
	}

	gotLoan, err := store.Loans.GetByID(ctx, loan.ID)
	if err != nil {
		t.Fatalf("get loan: %v", err)
	}
	if gotLoan.BookTitle != book.Title || gotLoan.BorrowerName != borrower.Name {
		t.Errorf("expected joined book/borrower names, got %+v", gotLoan)
	}
	if gotLoan.Status(time.Now().UTC()) != models.LoanStatusActive {
		t.Errorf("expected active status, got %s", gotLoan.Status(time.Now().UTC()))
	}

	if err := store.Loans.MarkReturned(ctx, loan.ID, time.Now().UTC()); err != nil {
		t.Fatalf("mark returned: %v", err)
	}
	if err := store.Loans.MarkReturned(ctx, loan.ID, time.Now().UTC()); err != ErrAlreadyReturned {
		t.Errorf("expected ErrAlreadyReturned on double-return, got %v", err)
	}
	if err := store.Books.IncrementAvailable(ctx, book.ID); err != nil {
		t.Fatalf("increment available: %v", err)
	}

	final, err := store.Books.GetByID(ctx, book.ID)
	if err != nil {
		t.Fatalf("get book: %v", err)
	}
	if final.AvailableCopies != 1 {
		t.Errorf("expected available_copies=1 after 2 borrows + 1 return, got %d", final.AvailableCopies)
	}

	if err := store.Authors.Delete(ctx, author.ID); err == nil {
		t.Error("expected deleting an author with existing books to fail (ON DELETE RESTRICT)")
	}
}

// TestStore_WithinTx_RollsBackOnError proves the transactional guarantee
// the loan service depends on: if any step fails, nothing committed.
func TestStore_WithinTx_RollsBackOnError(t *testing.T) {
	db, err := Open(context.Background(), ":memory:")
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer func() { _ = db.Close() }()
	store := NewStore(db)
	ctx := context.Background()

	author := &models.Author{Name: "Author"}
	_ = store.Authors.Create(ctx, author)

	txErr := errors.New("boom")
	err = store.WithinTx(ctx, func(tx *Store) error {
		book := &models.Book{Title: "Should not persist", AuthorID: author.ID, TotalCopies: 1}
		if err := tx.Books.Create(ctx, book); err != nil {
			return err
		}
		return txErr
	})
	if err == nil {
		t.Fatal("expected WithinTx to propagate the callback's error")
	}

	_, total, err := store.Books.List(ctx, BookFilter{}, 10, 0)
	if err != nil {
		t.Fatalf("list books: %v", err)
	}
	if total != 0 {
		t.Errorf("expected the book insert to be rolled back, but found %d books", total)
	}
}
