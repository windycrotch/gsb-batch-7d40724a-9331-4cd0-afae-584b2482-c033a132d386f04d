package validator

import (
	"testing"

	"Library-Management-Backend/internal/apperror"
)

type testDTO struct {
	Name  string `validate:"required,min=1,max=10"`
	Email string `validate:"required,email"`
}

func TestStruct_Valid(t *testing.T) {
	err := Struct(&testDTO{Name: "Alice", Email: "alice@example.com"})
	if err != nil {
		t.Errorf("expected no error for a valid struct, got %v", err)
	}
}

func TestStruct_MissingRequiredAndBadEmail(t *testing.T) {
	err := Struct(&testDTO{Name: "", Email: "not-an-email"})
	appErr, ok := apperror.As(err)
	if !ok {
		t.Fatalf("expected an *apperror.Error, got %T: %v", err, err)
	}
	if appErr.Code != apperror.CodeValidation {
		t.Errorf("expected CodeValidation, got %s", appErr.Code)
	}
	if _, ok := appErr.Fields["name"]; !ok {
		t.Errorf("expected a field error for 'name', got %+v", appErr.Fields)
	}
	if _, ok := appErr.Fields["email"]; !ok {
		t.Errorf("expected a field error for 'email', got %+v", appErr.Fields)
	}
}
