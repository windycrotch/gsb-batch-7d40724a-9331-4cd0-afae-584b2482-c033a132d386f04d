package repository

import (
	"context"
	"errors"
	"testing"

	"Library-Management-Backend/internal/models"
)

func seedAuthor(t *testing.T, store *Store, name string) *models.Author {
	t.Helper()
	a := &models.Author{Name: name}
	if err := store.Authors.Create(context.Background(), a); err != nil {
		t.Fatalf("create author: %v", err)
	}
	return a
}

func TestBookRepository_GetByID_NotFound(t *testing.T) {
	store := newTestDB(t)
	if _, err := store.Books.GetByID(context.Background(), 9999); err != ErrNotFound {
		t.Errorf("expected ErrNotFound, got %v", err)
	}
}

func TestBookRepository_Update(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()
	author := seedAuthor(t, store, "Author")

	book := &models.Book{Title: "Original", AuthorID: author.ID, TotalCopies: 3}
	if err := store.Books.Create(ctx, book); err != nil {
		t.Fatalf("create: %v", err)
	}

	book.Title = "Renamed"
	book.Genre = "Fantasy"
	book.TotalCopies = 5
	if err := store.Books.Update(ctx, book); err != nil {
		t.Fatalf("update: %v", err)
	}

	got, err := store.Books.GetByID(ctx, book.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Title != "Renamed" || got.Genre != "Fantasy" || got.TotalCopies != 5 {
		t.Errorf("expected updated fields to persist, got %+v", got)
	}
}

func TestBookRepository_Update_NotFound(t *testing.T) {
	store := newTestDB(t)
	author := seedAuthor(t, store, "Author")
	err := store.Books.Update(context.Background(), &models.Book{ID: 9999, Title: "Ghost", AuthorID: author.ID, TotalCopies: 1})
	if err != ErrNotFound {
		t.Errorf("expected ErrNotFound, got %v", err)
	}
}

func TestBookRepository_Update_UnknownAuthor(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()
	author := seedAuthor(t, store, "Author")

	book := &models.Book{Title: "Book", AuthorID: author.ID, TotalCopies: 1}
	if err := store.Books.Create(ctx, book); err != nil {
		t.Fatalf("create: %v", err)
	}

	book.AuthorID = 9999
	if err := store.Books.Update(ctx, book); err == nil {
		t.Error("expected an error updating a book to reference a nonexistent author")
	}
}

// TestBookRepository_Update_AdjustsAvailabilityWithTotal checks the
// accounting invariant survives an edit to total_copies: growing the
// shelf makes the extra copies available, and shrinking it reduces
// availability by the same amount — outstanding loans are never silently
// stranded.
func TestBookRepository_Update_AdjustsAvailabilityWithTotal(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()
	author := seedAuthor(t, store, "Author")

	book := &models.Book{Title: "Book", AuthorID: author.ID, TotalCopies: 2}
	if err := store.Books.Create(ctx, book); err != nil {
		t.Fatalf("create: %v", err)
	}
	// Claim one copy with a loan to create an outstanding borrow.
	if err := store.Books.DecrementAvailable(ctx, book.ID); err != nil {
		t.Fatalf("decrement: %v", err)
	}

	// Grow 2 -> 4: available 1 -> 3.
	book.TotalCopies = 4
	if err := store.Books.Update(ctx, book); err != nil {
		t.Fatalf("grow update: %v", err)
	}
	got, err := store.Books.GetByID(ctx, book.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.TotalCopies != 4 || got.AvailableCopies != 3 {
		t.Errorf("expected 3 of 4 available after growing the shelf, got %d of %d", got.AvailableCopies, got.TotalCopies)
	}

	// Shrink 4 -> 2: available 3 -> 1, still exactly total - one on loan.
	got.TotalCopies = 2
	if err := store.Books.Update(ctx, got); err != nil {
		t.Fatalf("shrink update: %v", err)
	}
	got, err = store.Books.GetByID(ctx, book.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.TotalCopies != 2 || got.AvailableCopies != 1 {
		t.Errorf("expected 1 of 2 available after shrinking the shelf, got %d of %d", got.AvailableCopies, got.TotalCopies)
	}
}

// TestBookRepository_Update_CannotShrinkBelowOnLoan rejects an edit that
// would make total_copies smaller than the number of copies currently on
// loan, rather than driving available_copies negative.
func TestBookRepository_Update_CannotShrinkBelowOnLoan(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()
	author := seedAuthor(t, store, "Author")

	book := &models.Book{Title: "Book", AuthorID: author.ID, TotalCopies: 2}
	if err := store.Books.Create(ctx, book); err != nil {
		t.Fatalf("create: %v", err)
	}
	for i := 0; i < 2; i++ {
		if err := store.Books.DecrementAvailable(ctx, book.ID); err != nil {
			t.Fatalf("decrement %d: %v", i, err)
		}
	}

	book.TotalCopies = 1 // one fewer than the two copies on loan
	err := store.Books.Update(ctx, book)
	if !errors.Is(err, ErrCopiesBelowOnLoan) {
		t.Fatalf("expected ErrCopiesBelowOnLoan, got %v", err)
	}

	got, getErr := store.Books.GetByID(ctx, book.ID)
	if getErr != nil {
		t.Fatalf("get: %v", getErr)
	}
	if got.TotalCopies != 2 || got.AvailableCopies != 0 {
		t.Errorf("rejected update must leave the book unchanged, got %d of %d", got.AvailableCopies, got.TotalCopies)
	}
}

func TestBookRepository_Delete(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()
	author := seedAuthor(t, store, "Author")

	book := &models.Book{Title: "ToDelete", AuthorID: author.ID, TotalCopies: 1}
	if err := store.Books.Create(ctx, book); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := store.Books.Delete(ctx, book.ID); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := store.Books.GetByID(ctx, book.ID); err != ErrNotFound {
		t.Errorf("expected the book to be gone, got %v", err)
	}
}

func TestBookRepository_Delete_NotFound(t *testing.T) {
	store := newTestDB(t)
	if err := store.Books.Delete(context.Background(), 9999); err != ErrNotFound {
		t.Errorf("expected ErrNotFound, got %v", err)
	}
}

func TestBookRepository_List_Filters(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()
	author1 := seedAuthor(t, store, "Author One")
	author2 := seedAuthor(t, store, "Author Two")

	must := func(b *models.Book) {
		t.Helper()
		if err := store.Books.Create(ctx, b); err != nil {
			t.Fatalf("create book %+v: %v", b, err)
		}
	}
	must(&models.Book{Title: "SciFi by One", AuthorID: author1.ID, Genre: "SciFi", TotalCopies: 1})
	must(&models.Book{Title: "Fantasy by One", AuthorID: author1.ID, Genre: "Fantasy", TotalCopies: 1})
	must(&models.Book{Title: "SciFi by Two", AuthorID: author2.ID, Genre: "SciFi", TotalCopies: 1})

	byAuthor, total, err := store.Books.List(ctx, BookFilter{AuthorID: author1.ID}, 10, 0)
	if err != nil {
		t.Fatalf("list by author: %v", err)
	}
	if total != 2 || len(byAuthor) != 2 {
		t.Errorf("expected 2 books by author1, got total=%d len=%d", total, len(byAuthor))
	}

	byGenre, total, err := store.Books.List(ctx, BookFilter{Genre: "SciFi"}, 10, 0)
	if err != nil {
		t.Fatalf("list by genre: %v", err)
	}
	if total != 2 || len(byGenre) != 2 {
		t.Errorf("expected 2 SciFi books, got total=%d len=%d", total, len(byGenre))
	}

	combined, total, err := store.Books.List(ctx, BookFilter{AuthorID: author1.ID, Genre: "SciFi"}, 10, 0)
	if err != nil {
		t.Fatalf("list combined: %v", err)
	}
	if total != 1 || len(combined) != 1 {
		t.Errorf("expected exactly 1 book matching both filters, got total=%d len=%d", total, len(combined))
	}
}

func TestBookRepository_List_AvailableOnly(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()
	author := seedAuthor(t, store, "Author")

	available := &models.Book{Title: "Available", AuthorID: author.ID, TotalCopies: 1}
	unavailable := &models.Book{Title: "Unavailable", AuthorID: author.ID, TotalCopies: 1}
	if err := store.Books.Create(ctx, available); err != nil {
		t.Fatalf("create available: %v", err)
	}
	if err := store.Books.Create(ctx, unavailable); err != nil {
		t.Fatalf("create unavailable: %v", err)
	}
	if err := store.Books.DecrementAvailable(ctx, unavailable.ID); err != nil {
		t.Fatalf("decrement: %v", err)
	}

	results, total, err := store.Books.List(ctx, BookFilter{AvailableOnly: true}, 10, 0)
	if err != nil {
		t.Fatalf("list available only: %v", err)
	}
	if total != 1 || len(results) != 1 || results[0].ID != available.ID {
		t.Errorf("expected only the available book, got total=%d results=%+v", total, results)
	}
}
