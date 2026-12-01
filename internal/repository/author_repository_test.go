package repository

import (
	"context"
	"testing"

	"Library-Management-Backend/internal/models"
)

func newTestDB(t *testing.T) *Store {
	t.Helper()
	db, err := Open(context.Background(), ":memory:")
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return NewStore(db)
}

func TestAuthorRepository_GetByID_NotFound(t *testing.T) {
	store := newTestDB(t)
	if _, err := store.Authors.GetByID(context.Background(), 9999); err != ErrNotFound {
		t.Errorf("expected ErrNotFound for a nonexistent author, got %v", err)
	}
}

func TestAuthorRepository_List_Pagination(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		if err := store.Authors.Create(ctx, &models.Author{Name: "Author"}); err != nil {
			t.Fatalf("create author: %v", err)
		}
	}

	page1, total, err := store.Authors.List(ctx, 2, 0)
	if err != nil {
		t.Fatalf("list page 1: %v", err)
	}
	if total != 5 {
		t.Errorf("expected total=5, got %d", total)
	}
	if len(page1) != 2 {
		t.Fatalf("expected 2 authors on page 1, got %d", len(page1))
	}

	page2, _, err := store.Authors.List(ctx, 2, 2)
	if err != nil {
		t.Fatalf("list page 2: %v", err)
	}
	if len(page2) != 2 {
		t.Fatalf("expected 2 authors on page 2, got %d", len(page2))
	}
	if page1[0].ID == page2[0].ID {
		t.Error("expected page 1 and page 2 to contain different authors")
	}

	lastPage, _, err := store.Authors.List(ctx, 2, 4)
	if err != nil {
		t.Fatalf("list last page: %v", err)
	}
	if len(lastPage) != 1 {
		t.Errorf("expected 1 author on the final partial page, got %d", len(lastPage))
	}
}

func TestAuthorRepository_Update(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()

	author := &models.Author{Name: "Original", Bio: "before"}
	if err := store.Authors.Create(ctx, author); err != nil {
		t.Fatalf("create: %v", err)
	}

	author.Name = "Updated"
	author.Bio = "after"
	if err := store.Authors.Update(ctx, author); err != nil {
		t.Fatalf("update: %v", err)
	}

	got, err := store.Authors.GetByID(ctx, author.ID)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if got.Name != "Updated" || got.Bio != "after" {
		t.Errorf("expected updated fields to persist, got %+v", got)
	}
	if !got.UpdatedAt.After(got.CreatedAt) && !got.UpdatedAt.Equal(got.CreatedAt) {
		t.Errorf("expected updatedAt >= createdAt, got created=%v updated=%v", got.CreatedAt, got.UpdatedAt)
	}
}

func TestAuthorRepository_Update_NotFound(t *testing.T) {
	store := newTestDB(t)
	err := store.Authors.Update(context.Background(), &models.Author{ID: 9999, Name: "Ghost"})
	if err != ErrNotFound {
		t.Errorf("expected ErrNotFound updating a nonexistent author, got %v", err)
	}
}

func TestAuthorRepository_Delete_NotFound(t *testing.T) {
	store := newTestDB(t)
	if err := store.Authors.Delete(context.Background(), 9999); err != ErrNotFound {
		t.Errorf("expected ErrNotFound deleting a nonexistent author, got %v", err)
	}
}
