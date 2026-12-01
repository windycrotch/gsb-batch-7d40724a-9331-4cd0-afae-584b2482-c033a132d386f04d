package auth

import (
	"testing"
	"time"
)

func TestAuthenticator_Authenticate(t *testing.T) {
	a, err := NewAuthenticator("admin", "correct-password")
	if err != nil {
		t.Fatalf("NewAuthenticator failed: %v", err)
	}

	if err := a.Authenticate("admin", "correct-password"); err != nil {
		t.Errorf("expected correct credentials to authenticate, got %v", err)
	}
	if err := a.Authenticate("admin", "wrong-password"); err != ErrInvalidCredentials {
		t.Errorf("expected ErrInvalidCredentials for wrong password, got %v", err)
	}
	if err := a.Authenticate("someone-else", "correct-password"); err != ErrInvalidCredentials {
		t.Errorf("expected ErrInvalidCredentials for wrong username, got %v", err)
	}
	if err := a.Authenticate("", ""); err != ErrInvalidCredentials {
		t.Errorf("expected ErrInvalidCredentials for empty credentials, got %v", err)
	}
}

func TestIssueAndParseToken_RoundTrip(t *testing.T) {
	token, expiresAt, err := IssueToken("secret", time.Hour, "admin")
	if err != nil {
		t.Fatalf("IssueToken failed: %v", err)
	}
	if token == "" {
		t.Fatal("expected a non-empty token")
	}
	if !expiresAt.After(time.Now()) {
		t.Errorf("expected expiresAt in the future, got %v", expiresAt)
	}

	username, err := ParseToken("secret", token)
	if err != nil {
		t.Fatalf("ParseToken failed: %v", err)
	}
	if username != "admin" {
		t.Errorf("expected username 'admin', got %q", username)
	}
}

func TestParseToken_WrongSecret(t *testing.T) {
	token, _, err := IssueToken("secret-a", time.Hour, "admin")
	if err != nil {
		t.Fatalf("IssueToken failed: %v", err)
	}
	if _, err := ParseToken("secret-b", token); err != ErrInvalidToken {
		t.Errorf("expected ErrInvalidToken for a token signed with a different secret, got %v", err)
	}
}

func TestParseToken_Expired(t *testing.T) {
	token, _, err := IssueToken("secret", -time.Hour, "admin")
	if err != nil {
		t.Fatalf("IssueToken failed: %v", err)
	}
	if _, err := ParseToken("secret", token); err != ErrInvalidToken {
		t.Errorf("expected ErrInvalidToken for an expired token, got %v", err)
	}
}

func TestParseToken_Garbage(t *testing.T) {
	if _, err := ParseToken("secret", "not-a-jwt-at-all"); err != ErrInvalidToken {
		t.Errorf("expected ErrInvalidToken for a garbage string, got %v", err)
	}
}
