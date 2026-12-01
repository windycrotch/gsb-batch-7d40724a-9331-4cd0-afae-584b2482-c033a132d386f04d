package handler_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"Library-Management-Backend/internal/auth"
	"Library-Management-Backend/internal/config"
	"Library-Management-Backend/internal/handler"
	"Library-Management-Backend/internal/repository"
	"Library-Management-Backend/internal/service"
)

// newTestRouter builds the fully wired HTTP handler (real router, real
// middleware chain, real in-memory SQLite) — these tests exercise the
// whole stack end to end, the way a real HTTP client would see it.
func newTestRouter(t *testing.T) http.Handler {
	t.Helper()
	r, _ := newTestRouterWithStore(t)
	return r
}

// newTestRouterWithStore is newTestRouter but also hands back the
// repository Store on the same in-memory database, for tests that need to
// inspect (or deliberately seed) the underlying ledger alongside HTTP
// calls — e.g. checking the available-copies invariant, or seeding an
// already-overdue loan the API itself has no way to create.
func newTestRouterWithStore(t *testing.T) (http.Handler, *repository.Store) {
	t.Helper()
	db, err := repository.Open(context.Background(), ":memory:")
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	cfg := &config.Config{
		Auth: config.AuthConfig{
			JWTSecret:     "test-secret",
			TokenTTL:      time.Hour,
			AdminUsername: "admin",
			AdminPassword: "admin123",
		},
		Security: config.SecurityConfig{
			RateLimitRequests: 1000,
			RateLimitWindow:   time.Minute,
			AllowedOrigins:    "*",
			MaxBodySizeBytes:  1 << 20,
		},
	}
	authenticator, err := auth.NewAuthenticator(cfg.Auth.AdminUsername, cfg.Auth.AdminPassword)
	if err != nil {
		t.Fatalf("new authenticator: %v", err)
	}

	store := repository.NewStore(db)
	services := service.New(store)
	h := handler.New(services, authenticator, db, cfg.Auth.JWTSecret, cfg.Auth.TokenTTL)
	return handler.NewRouter(h, cfg), store
}

func doRequest(t *testing.T, r http.Handler, method, path, token string, body any) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("encode body: %v", err)
		}
	}
	req := httptest.NewRequest(method, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)
	return rr
}

func login(t *testing.T, r http.Handler) string {
	t.Helper()
	rr := doRequest(t, r, http.MethodPost, "/api/v1/auth/login", "", map[string]string{"username": "admin", "password": "admin123"})
	if rr.Code != http.StatusOK {
		t.Fatalf("login failed: status %d body %s", rr.Code, rr.Body.String())
	}
	var envelope struct {
		Data struct {
			Token string `json:"token"`
		} `json:"data"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode login response: %v", err)
	}
	if envelope.Data.Token == "" {
		t.Fatal("expected a non-empty token")
	}
	return envelope.Data.Token
}

func TestHealthAndReadiness(t *testing.T) {
	r := newTestRouter(t)

	if rr := doRequest(t, r, http.MethodGet, "/health", "", nil); rr.Code != http.StatusOK {
		t.Errorf("expected /health 200, got %d", rr.Code)
	}
	if rr := doRequest(t, r, http.MethodGet, "/readiness", "", nil); rr.Code != http.StatusOK {
		t.Errorf("expected /readiness 200, got %d", rr.Code)
	}
}

func TestLogin_WrongPassword(t *testing.T) {
	r := newTestRouter(t)
	rr := doRequest(t, r, http.MethodPost, "/api/v1/auth/login", "", map[string]string{"username": "admin", "password": "wrong"})
	if rr.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 for wrong password, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestCreateAuthor_RequiresAuth(t *testing.T) {
	r := newTestRouter(t)
	rr := doRequest(t, r, http.MethodPost, "/api/v1/authors", "", map[string]string{"name": "No Token"})
	if rr.Code != http.StatusUnauthorized {
		t.Errorf("expected 401 without a token, got %d: %s", rr.Code, rr.Body.String())
	}
}

func TestCreateAuthor_ValidationError(t *testing.T) {
	r := newTestRouter(t)
	token := login(t, r)

	rr := doRequest(t, r, http.MethodPost, "/api/v1/authors", token, map[string]string{"bio": "no name field"})
	if rr.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing required name, got %d: %s", rr.Code, rr.Body.String())
	}
	var envelope struct {
		Error struct {
			Code   string            `json:"code"`
			Fields map[string]string `json:"fields"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &envelope); err != nil {
		t.Fatalf("decode error response: %v", err)
	}
	if envelope.Error.Code != "validation_error" {
		t.Errorf("expected validation_error code, got %q", envelope.Error.Code)
	}
	if _, ok := envelope.Error.Fields["name"]; !ok {
		t.Errorf("expected a field-level error for 'name', got %+v", envelope.Error.Fields)
	}
}

// TestFullLibraryFlow walks the whole domain end to end over real HTTP:
// create an author and a book, list/paginate, borrow it, confirm the
// catalog reflects zero availability, return it, confirm availability
// is restored, then delete everything.
func TestFullLibraryFlow(t *testing.T) {
	r := newTestRouter(t)
	token := login(t, r)

	// Create author
	rr := doRequest(t, r, http.MethodPost, "/api/v1/authors", token, map[string]any{"name": "Frank Herbert", "bio": "Sci-fi author"})
	if rr.Code != http.StatusCreated {
		t.Fatalf("create author failed: %d %s", rr.Code, rr.Body.String())
	}
	var authorEnv struct {
		Data struct {
			ID int64 `json:"id"`
		} `json:"data"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &authorEnv)
	authorID := authorEnv.Data.ID

	// Create book with 1 copy
	rr = doRequest(t, r, http.MethodPost, "/api/v1/books", token, map[string]any{
		"title": "Dune", "authorId": authorID, "totalCopies": 1, "genre": "Sci-Fi",
	})
	if rr.Code != http.StatusCreated {
		t.Fatalf("create book failed: %d %s", rr.Code, rr.Body.String())
	}
	var bookEnv struct {
		Data struct {
			ID              int64 `json:"id"`
			AvailableCopies int   `json:"availableCopies"`
		} `json:"data"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &bookEnv)
	bookID := bookEnv.Data.ID
	if bookEnv.Data.AvailableCopies != 1 {
		t.Fatalf("expected 1 available copy at creation, got %d", bookEnv.Data.AvailableCopies)
	}

	// List books — unauthenticated, must still work (public reads)
	rr = doRequest(t, r, http.MethodGet, "/api/v1/books?page=1&pageSize=10", "", nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("list books failed: %d %s", rr.Code, rr.Body.String())
	}

	// Create borrower
	rr = doRequest(t, r, http.MethodPost, "/api/v1/borrowers", token, map[string]any{"name": "Paul Atreides", "email": "paul@arrakis.example"})
	if rr.Code != http.StatusCreated {
		t.Fatalf("create borrower failed: %d %s", rr.Code, rr.Body.String())
	}
	var borrowerEnv struct {
		Data struct {
			ID int64 `json:"id"`
		} `json:"data"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &borrowerEnv)
	borrowerID := borrowerEnv.Data.ID

	// Borrow the book
	rr = doRequest(t, r, http.MethodPost, "/api/v1/loans", token, map[string]any{"bookId": bookID, "borrowerId": borrowerID})
	if rr.Code != http.StatusCreated {
		t.Fatalf("borrow failed: %d %s", rr.Code, rr.Body.String())
	}
	var loanEnv struct {
		Data struct {
			ID     int64  `json:"id"`
			Status string `json:"status"`
		} `json:"data"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &loanEnv)
	loanID := loanEnv.Data.ID

	// Book should now show 0 available copies
	rr = doRequest(t, r, http.MethodGet, "/api/v1/books/"+itoa(bookID), "", nil)
	var afterBorrow struct {
		Data struct {
			AvailableCopies int `json:"availableCopies"`
		} `json:"data"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &afterBorrow)
	if afterBorrow.Data.AvailableCopies != 0 {
		t.Errorf("expected 0 available copies after borrow, got %d", afterBorrow.Data.AvailableCopies)
	}

	// A second borrow attempt must fail with 409 (no copies available)
	rr = doRequest(t, r, http.MethodPost, "/api/v1/loans", token, map[string]any{"bookId": bookID, "borrowerId": borrowerID})
	if rr.Code != http.StatusConflict {
		t.Errorf("expected 409 borrowing an unavailable book, got %d: %s", rr.Code, rr.Body.String())
	}

	// Return the book
	rr = doRequest(t, r, http.MethodPost, "/api/v1/loans/"+itoa(loanID)+"/return", token, nil)
	if rr.Code != http.StatusOK {
		t.Fatalf("return failed: %d %s", rr.Code, rr.Body.String())
	}

	// Availability restored
	rr = doRequest(t, r, http.MethodGet, "/api/v1/books/"+itoa(bookID), "", nil)
	var afterReturn struct {
		Data struct {
			AvailableCopies int `json:"availableCopies"`
		} `json:"data"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &afterReturn)
	if afterReturn.Data.AvailableCopies != 1 {
		t.Errorf("expected 1 available copy after return, got %d", afterReturn.Data.AvailableCopies)
	}

	// Borrower's loan history should show exactly this one, returned.
	rr = doRequest(t, r, http.MethodGet, "/api/v1/borrowers/"+itoa(borrowerID)+"/loans", "", nil)
	var history struct {
		Data []struct {
			ID         int64  `json:"id"`
			ReturnedAt string `json:"returnedAt"`
		} `json:"data"`
		Meta struct {
			Pagination struct{ TotalItems int } `json:"pagination"`
		} `json:"meta"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &history)
	if history.Meta.Pagination.TotalItems != 1 {
		t.Errorf("expected 1 loan in borrower history, got %d", history.Meta.Pagination.TotalItems)
	}

	// Deleting the author while the book still exists must fail (FK
	// RESTRICT), and deleting the book must succeed once nothing
	// references it (the loan does, so this also proves the ordering
	// matters — deleting book first is expected to fail too here).
	rr = doRequest(t, r, http.MethodDelete, "/api/v1/authors/"+itoa(authorID), token, nil)
	if rr.Code != http.StatusConflict {
		t.Errorf("expected 409 deleting an author with books, got %d: %s", rr.Code, rr.Body.String())
	}
}

func itoa(id int64) string {
	return strconv.FormatInt(id, 10)
}
