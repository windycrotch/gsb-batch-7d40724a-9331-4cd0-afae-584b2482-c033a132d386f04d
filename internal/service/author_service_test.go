package service

import (
	"context"
	"testing"

	"Library-Management-Backend/internal/apperror"
	"Library-Management-Backend/internal/models"
)

func TestAuthorService_CRUD(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()

	author := &models.Author{Name: "Ursula K. Le Guin", Bio: "Sci-fi author"}
	if err := svc.Authors.Create(ctx, author); err != nil {
		t.Fatalf("Create failed: %v", err)
	}
	if author.ID == 0 {
		t.Fatal("expected a generated ID")
	}

	got, err := svc.Authors.Get(ctx, author.ID)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if got.Name != "Ursula K. Le Guin" {
		t.Errorf("unexpected author: %+v", got)
	}

	got.Name = "Updated Name"
	if err := svc.Authors.Update(ctx, got); err != nil {
		t.Fatalf("Update failed: %v", err)
	}
	updated, err := svc.Authors.Get(ctx, author.ID)
	if err != nil {
		t.Fatalf("Get after update failed: %v", err)
	}
	if updated.Name != "Updated Name" {
		t.Errorf("expected the update to persist, got %+v", updated)
	}

	if err := svc.Authors.Delete(ctx, author.ID); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if _, err := svc.Authors.Get(ctx, author.ID); err == nil {
		t.Error("expected the author to be gone after Delete")
	}
}

func TestAuthorService_Get_NotFound(t *testing.T) {
	svc, _ := newTestServices(t)
	_, err := svc.Authors.Get(context.Background(), 9999)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeNotFound {
		t.Errorf("expected a not-found apperror, got %v", err)
	}
}

func TestAuthorService_Update_NotFound(t *testing.T) {
	svc, _ := newTestServices(t)
	err := svc.Authors.Update(context.Background(), &models.Author{ID: 9999, Name: "Ghost"})
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeNotFound {
		t.Errorf("expected a not-found apperror, got %v", err)
	}
}

func TestAuthorService_Delete_NotFound(t *testing.T) {
	svc, _ := newTestServices(t)
	err := svc.Authors.Delete(context.Background(), 9999)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeNotFound {
		t.Errorf("expected a not-found apperror, got %v", err)
	}
}

func TestAuthorService_Delete_ConflictWhenReferenced(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	author := &models.Author{Name: "Referenced Author"}
	if err := svc.Authors.Create(ctx, author); err != nil {
		t.Fatalf("create author: %v", err)
	}
	book := &models.Book{Title: "Book", AuthorID: author.ID, TotalCopies: 1}
	if err := svc.Books.Create(ctx, book); err != nil {
		t.Fatalf("create book: %v", err)
	}

	err := svc.Authors.Delete(ctx, author.ID)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeConflict {
		t.Errorf("expected a conflict apperror deleting an author with books, got %v", err)
	}
}

func TestAuthorService_List(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		if err := svc.Authors.Create(ctx, &models.Author{Name: "Author"}); err != nil {
			t.Fatalf("create: %v", err)
		}
	}

	page, err := svc.Authors.List(ctx, 1, 2)
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if page.TotalItems != 3 || len(page.Items) != 2 || page.TotalPages != 2 {
		t.Errorf("unexpected page: %+v", page)
	}
}
