package service

import (
	"context"
	"testing"

	"Library-Management-Backend/internal/apperror"
	"Library-Management-Backend/internal/models"
)

func TestBorrowerService_CRUD(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()

	b := &models.Borrower{Name: "Paul Atreides", Email: "paul@arrakis.example"}
	if err := svc.Borrowers.Create(ctx, b); err != nil {
		t.Fatalf("Create failed: %v", err)
	}

	got, err := svc.Borrowers.Get(ctx, b.ID)
	if err != nil {
		t.Fatalf("Get failed: %v", err)
	}
	if got.Email != "paul@arrakis.example" {
		t.Errorf("unexpected borrower: %+v", got)
	}

	got.Name = "Muad'Dib"
	if err := svc.Borrowers.Update(ctx, got); err != nil {
		t.Fatalf("Update failed: %v", err)
	}
	updated, _ := svc.Borrowers.Get(ctx, b.ID)
	if updated.Name != "Muad'Dib" {
		t.Errorf("expected the update to persist, got %+v", updated)
	}

	if err := svc.Borrowers.Delete(ctx, b.ID); err != nil {
		t.Fatalf("Delete failed: %v", err)
	}
	if _, err := svc.Borrowers.Get(ctx, b.ID); err == nil {
		t.Error("expected the borrower to be gone after Delete")
	}
}

func TestBorrowerService_Create_DuplicateEmail(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	a := &models.Borrower{Name: "A", Email: "dup@example.com"}
	b := &models.Borrower{Name: "B", Email: "dup@example.com"}
	if err := svc.Borrowers.Create(ctx, a); err != nil {
		t.Fatalf("create a: %v", err)
	}

	err := svc.Borrowers.Create(ctx, b)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeConflict {
		t.Errorf("expected a conflict apperror for a duplicate email, got %v", err)
	}
}

func TestBorrowerService_Get_NotFound(t *testing.T) {
	svc, _ := newTestServices(t)
	_, err := svc.Borrowers.Get(context.Background(), 9999)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeNotFound {
		t.Errorf("expected a not-found apperror, got %v", err)
	}
}

func TestBorrowerService_Delete_ConflictWhenReferenced(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	bookID, borrowerID := seedBookAndBorrower(t, svc, 1)
	if _, err := svc.Loans.Borrow(ctx, bookID, borrowerID, 0); err != nil {
		t.Fatalf("borrow: %v", err)
	}

	err := svc.Borrowers.Delete(ctx, borrowerID)
	appErr, ok := apperror.As(err)
	if !ok || appErr.Code != apperror.CodeConflict {
		t.Errorf("expected a conflict apperror deleting a borrower with loan history, got %v", err)
	}
}

func TestBorrowerService_List(t *testing.T) {
	svc, _ := newTestServices(t)
	ctx := context.Background()
	for i := 0; i < 2; i++ {
		email := string(rune('a'+i)) + "@example.com"
		if err := svc.Borrowers.Create(ctx, &models.Borrower{Name: "Borrower", Email: email}); err != nil {
			t.Fatalf("create: %v", err)
		}
	}
	page, err := svc.Borrowers.List(ctx, 1, 10)
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if page.TotalItems != 2 {
		t.Errorf("expected 2 borrowers, got %d", page.TotalItems)
	}
}
