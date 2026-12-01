package service

import (
	"context"
	"testing"

	"Library-Management-Backend/internal/apperror"
	"Library-Management-Backend/internal/models"
)

func TestBookService_CRUD(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()

	author := &models.Author{Name: "Author"}
	if err := svc.Authors.Create(ctx, author); err != nil {
		t.Fatalf("create author: %v", err)
	}

	book := &models.Book{Title: "Dune", AuthorID: author.ID, TotalCopies: 2, Genre: "Sci-Fi"}
	if err := svc.Books.Create(ctx, book); err != nil {
		t.Fatalf("Create failed: %v", err)
	}
	if book.AvailableCopies != 2 {
		t.Errorf("expected available copies to seed from total copies, got %d", book.AvailableCopies)
	}

	got, err := svc.Books.Get(ctx, book.ID)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if got.AuthorName != "Author" {
		t.Errorf("expected joined author name, got %+v", got)
	}

	got.Title = "Dune Messiah"
	got.TotalCopies = 3
	if err := svc.Books.Update(ctx, got); err != nil {
		t.Fatalf("Update failed: %v", err)
	}
	updated, _ := svc.Books.Get(ctx, book.ID)
	if updated.Title != "Dune Messiah" {
		t.Errorf("expected the update to persist, got %+v", updated)
	}

	if err := svc.Books.Delete(ctx, book.ID); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if _, err := svc.Books.Get(ctx, book.ID); err == nil {
		t.Error("expected the book to be gone after Delete")
	}
}

func TestBookService_Create_UnknownAuthor(t *testing.T) {
	svc, _ := newTestServices(t)
	err := svc.Books.Create(context.Background(), &models.Book{Title: "Orphan", AuthorID: 9999, TotalCopies: 1})
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeValidation {
		t.Errorf("expected a validation apperror for an unknown author, got %v", err)
	}
}

func TestBookService_Create_DuplicateISBN(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	author := &models.Author{Name: "Author"}
	if err := svc.Authors.Create(ctx, author); err != nil {
		t.Fatalf("create author: %v", err)
	}

	first := &models.Book{Title: "First", AuthorID: author.ID, TotalCopies: 1, ISBN: "111"}
	second := &models.Book{Title: "Second", AuthorID: author.ID, TotalCopies: 1, ISBN: "111"}
	if err := svc.Books.Create(ctx, first); err != nil {
		t.Fatalf("create first: %v", err)
	}
	err := svc.Books.Create(ctx, second)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeConflict {
		t.Errorf("expected a conflict apperror for a duplicate ISBN, got %v", err)
	}
}

func TestBookService_Get_NotFound(t *testing.T) {
	svc, _ := newTestServices(t)
	_, err := svc.Books.Get(context.Background(), 9999)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeNotFound {
		t.Errorf("expected a not-found apperror, got %v", err)
	}
}

func TestBookService_Delete_ConflictWhenReferenced(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 1)
	if _, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0); err != nil {
		t.Fatalf("borrow: %v", err)
	}

	err := svc.Books.Delete(ctx, bookID)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeConflict {
		t.Errorf("expected a conflict apperror deleting a book with loan history, got %v", err)
	}
}

func TestBookService_List(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	author := &models.Author{Name: "Author"}
	if err := svc.Authors.Create(ctx, author); err != nil {
		t.Fatalf("create author: %v", err)
	}
	if err := svc.Books.Create(ctx, &models.Book{Title: "Book A", AuthorID: author.ID, TotalCopies: 1, Genre: "Drama"}); err != nil {
		t.Fatalf("create book a: %v", err)
	}
	if err := svc.Books.Create(ctx, &models.Book{Title: "Book B", AuthorID: author.ID, TotalCopies: 1, Genre: "Comedy"}); err != nil {
		t.Fatalf("create book b: %v", err)
	}

	page, err := svc.Books.List(ctx, BookListParams{Genre: "Drama"})
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if page.TotalItems != 1 || page.Items[0].Title != "Book A" {
		t.Errorf("expected genre filter to narrow to Book A, got %+v", page)
	}
}
