package auth

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/qf-studio/auth-service/internal/domain"
)

// These tests pin the "failed revocation markers must not be swallowed"
// contract: every session-ending operation that already mutated durable state
// (password, email) must return the revocation failure to its caller instead
// of logging it and reporting success.

func TestChangePassword_SessionRevocationFailureIsReturned(t *testing.T) {
	existingHash := "$argon2id$v=19$m=19456,t=2,p=1$dGVzdHNhbHQ$dGVzdGhhc2g"
	users := &mockUserRepository{
		findByIDFn: func(_ context.Context, _ string) (*domain.User, error) {
			return &domain.User{ID: "user-1", PasswordHash: existingHash}, nil
		},
		updatePasswordHashFn: func(_ context.Context, _ string, _ string) error { return nil },
	}
	hasher := &mockHasher{
		verifyFn: func(pwd, hash string) (bool, error) { return pwd == "old-password-12345", nil },
	}
	tokens := &mockRefreshTokenRepository{
		revokeAllForUser: func(_ context.Context, _ string) error { return fmt.Errorf("redis down") },
	}

	svc := newUnitService(t, users, tokens, &mockTokenIssuer{}, hasher)
	err := svc.ChangePassword(context.Background(), "user-1", "old-password-12345", "new-password-67890")
	require.Error(t, err, "a failed revoke-all must fail the change instead of silently leaving old sessions live")
}

func TestConfirmEmailChange_SessionRevocationFailureIsReturned(t *testing.T) {
	users := &mockUserRepository{
		consumeEmailChangeTokenFn: func(_ context.Context, _ string) (*domain.User, error) {
			return &domain.User{ID: "user-1", Email: "new@example.com"}, nil
		},
	}
	tokens := &mockRefreshTokenRepository{
		revokeAllForUser: func(_ context.Context, _ string) error { return fmt.Errorf("redis down") },
	}
	svc := newUnitService(t, users, tokens, &mockTokenIssuer{}, &mockHasher{})

	err := svc.ConfirmEmailChange(context.Background(), "valid-change-token")
	require.Error(t, err)
}

func TestRevertEmailChange_SessionRevocationFailureIsReturned(t *testing.T) {
	users := &mockUserRepository{
		consumeEmailRevertTokenFn: func(_ context.Context, _ string) (*domain.User, error) {
			return &domain.User{ID: "user-1", Email: "alice@example.com"}, nil
		},
	}
	tokens := &mockRefreshTokenRepository{
		revokeAllForUser: func(_ context.Context, _ string) error { return fmt.Errorf("redis down") },
	}
	svc := newUnitService(t, users, tokens, &mockTokenIssuer{}, &mockHasher{})

	err := svc.RevertEmailChange(context.Background(), "valid-revert-token")
	require.Error(t, err)
}
