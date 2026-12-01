package middleware

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"Library-Management-Backend/internal/auth"
)

func TestRequireAuth_MissingToken(t *testing.T) {
	handler := RequireAuth("secret")(okHandler())
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, httptest.NewRequest(http.MethodPost, "/", nil))

	if rr.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 with no Authorization header, got %d", rr.Code)
	}
}

func TestRequireAuth_InvalidToken(t *testing.T) {
	handler := RequireAuth("secret")(okHandler())
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	req.Header.Set("Authorization", "Bearer not-a-real-token")
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 for a garbage token, got %d", rr.Code)
	}
}

func TestRequireAuth_WrongScheme(t *testing.T) {
	handler := RequireAuth("secret")(okHandler())
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	req.Header.Set("Authorization", "Basic dXNlcjpwYXNz")
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 for a non-Bearer scheme, got %d", rr.Code)
	}
}

func TestRequireAuth_ValidToken(t *testing.T) {
	token, _, err := auth.IssueToken("secret", time.Hour, "admin")
	if err != nil {
		t.Fatalf("IssueToken failed: %v", err)
	}

	var gotUsername string
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUsername, _ = UsernameFromContext(r.Context())
		w.WriteHeader(http.StatusOK)
	})
	handler := RequireAuth("secret")(inner)

	req := httptest.NewRequest(http.MethodPost, "/", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("expected 200 for a valid token, got %d: %s", rr.Code, rr.Body.String())
	}
	if gotUsername != "admin" {
		t.Errorf("expected the authenticated username in context, got %q", gotUsername)
	}
}

func TestRequireAuth_TokenSignedWithDifferentSecret(t *testing.T) {
	token, _, err := auth.IssueToken("other-secret", time.Hour, "admin")
	if err != nil {
		t.Fatalf("IssueToken failed: %v", err)
	}
	handler := RequireAuth("secret")(okHandler())
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	req.Header.Set("Authorization", "Bearer "+token)
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)

	if rr.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 for a token signed with a different secret, got %d", rr.Code)
	}
}

func TestUsernameFromContext_Unset(t *testing.T) {
	if _, ok := UsernameFromContext(httptest.NewRequest(http.MethodGet, "/", nil).Context()); ok {
		t.Error("expected ok=false when no username is in context")
	}
}
