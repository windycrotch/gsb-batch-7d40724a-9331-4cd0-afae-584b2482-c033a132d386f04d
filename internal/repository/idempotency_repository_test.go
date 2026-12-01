package repository

import (
	"context"
	"errors"
	"testing"
)

func TestIdempotencyRepository_ClaimCompleteGet(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()

	if err := store.Idempotency.Claim(ctx, "borrow", "k1", "fp"); err != nil {
		t.Fatalf("claim: %v", err)
	}
	// Before Complete, a committed read still shows the claim (the row was
	// committed by Claim's caller in production; here we're directly on a
	// non-transactional handle, which also proves the row is persisted).
	rec, err := store.Idempotency.Get(ctx, "borrow", "k1")
	if err != nil {
		t.Fatalf("get pending: %v", err)
	}
	if rec.Outcome != IdempotencyPending || rec.Fingerprint != "fp" {
		t.Errorf("expected a pending claim with the stored fingerprint, got %+v", rec)
	}

	loanID := int64(42)
	if err := store.Idempotency.Complete(ctx, "borrow", "k1", IdempotencySuccess, &loanID, "", ""); err != nil {
		t.Fatalf("complete: %v", err)
	}
	rec, err = store.Idempotency.Get(ctx, "borrow", "k1")
	if err != nil {
		t.Fatalf("get complete: %v", err)
	}
	if rec.Outcome != IdempotencySuccess || rec.LoanID == nil || *rec.LoanID != loanID {
		t.Errorf("expected a successful record pointing at loan %d, got %+v", loanID, rec)
	}
}

func TestIdempotencyRepository_DuplicateClaimRejected(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()

	if err := store.Idempotency.Claim(ctx, "borrow", "dup", "fp"); err != nil {
		t.Fatalf("first claim: %v", err)
	}
	err := store.Idempotency.Claim(ctx, "borrow", "dup", "fp")
	if !errors.Is(err, ErrDuplicateIdempotencyKey) {
		t.Errorf("expected ErrDuplicateIdempotencyKey on a duplicate claim, got %v", err)
	}
}

func TestIdempotencyRepository_SameKeyDifferentOperationIndependent(t *testing.T) {
	store := newTestDB(t)
	ctx := context.Background()

	// The same client key may be used once for a borrow and once for a
	// return; the operation is part of the identity.
	if err := store.Idempotency.Claim(ctx, "borrow", "shared", "fp1"); err != nil {
		t.Fatalf("claim borrow: %v", err)
	}
	if err := store.Idempotency.Claim(ctx, "return", "shared", "fp2"); err != nil {
		t.Fatalf("claim return with same key should be independent: %v", err)
	}
}

func TestIdempotencyRepository_Get_NotFound(t *testing.T) {
	store := newTestDB(t)
	if _, err := store.Idempotency.Get(context.Background(), "borrow", "missing"); !errors.Is(err, ErrNotFound) {
		t.Errorf("expected ErrNotFound, got %v", err)
	}
}
