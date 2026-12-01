package repository

import (
	"context"
	"testing"

	"Library-Management-Backend/internal/models"
)

func TestBorrowerRepository_GetByID_NotFound(t *testing.T) {
	store := newTestDB(t)
	if _, err := store.Borrowers.GetByID(context.Background(), 9999); err != ErrNotFound {
		t.Errorf("expected ErrNotFound, got %v", err)
	}
}

func TestBorrowerRepository_List_Pagination(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		b := &models.Borrower{Name: "Borrower", Email: string(rune('a'+i)) + "@example.com"}
		if err := store.Borrowers.Create(ctx, b); err != nil {
			t.Fatalf("create borrower %d: %v", i, err)
		}
	}

	page, total, err := store.Borrowers.List(ctx, 10, 0)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if total != 3 || len(page) != 3 {
		t.Errorf("expected 3 borrowers, got total=%d len=%d", total, len(page))
	}
}

func TestBorrowerRepository_Update(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()

	b := &models.Borrower{Name: "Original", Email: "orig@example.com"}
	if err := store.Borrowers.Create(ctx, b); err != nil {
		t.Fatalf("create: %v", err)
	}

	b.Name = "Renamed"
	b.Phone = "555-1234"
	if err := store.Borrowers.Update(ctx, b); err != nil {
		t.Fatalf("update: %v", err)
	}

	got, err := store.Borrowers.GetByID(ctx, b.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Name != "Renamed" || got.Phone != "555-1234" {
		t.Errorf("expected updated fields to persist, got %+v", got)
	}
}

func TestBorrowerRepository_Update_DuplicateEmail(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()

	a := &models.Borrower{Name: "A", Email: "a@example.com"}
	b := &models.Borrower{Name: "B", Email: "b@example.com"}
	if err := store.Borrowers.Create(ctx, a); err != nil {
		t.Fatalf("create a: %v", err)
	}
	if err := store.Borrowers.Create(ctx, b); err != nil {
		t.Fatalf("create b: %v", err)
	}

	b.Email = a.Email
	if err := store.Borrowers.Update(ctx, b); err != ErrDuplicateEmail {
		t.Errorf("expected ErrDuplicateEmail updating to an email already in use, got %v", err)
	}
}

func TestBorrowerRepository_Update_NotFound(t *testing.T) {
	store := newTestDB(t)
	err := store.Borrowers.Update(context.Background(), &models.Borrower{ID: 9999, Name: "Ghost", Email: "ghost@example.com"})
	if err != ErrNotFound {
		t.Errorf("expected ErrNotFound, got %v", err)
	}
}

func TestBorrowerRepository_Delete(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()

	b := &models.Borrower{Name: "ToDelete", Email: "delete@example.com"}
	if err := store.Borrowers.Create(ctx, b); err != nil {
		t.Fatalf("create: %v", err)
	}
	if err := store.Borrowers.Delete(ctx, b.ID); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if _, err := store.Borrowers.GetByID(ctx, b.ID); err != ErrNotFound {
		t.Errorf("expected the borrower to be gone after delete, got %v", err)
	}
}

func TestBorrowerRepository_Delete_NotFound(t *testing.T) {
	store := newTestDB(t)
	if err := store.Borrowers.Delete(context.Background(), 9999); err != ErrNotFound {
		t.Errorf("expected ErrNotFound, got %v", err)
	}
}
