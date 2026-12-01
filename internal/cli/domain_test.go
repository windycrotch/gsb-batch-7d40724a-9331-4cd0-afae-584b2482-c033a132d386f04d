package cli

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
)

// newFakeServer returns an httptest server that speaks the same
// {data}/{error} JSON envelope shape as the real API, dispatching on
// exact method+path so each Client method can be exercised end to end
// without a real database or HTTP server.
func newFakeServer(t *testing.T) *httptest.Server {
	t.Helper()
	mux := http.NewServeMux()

	writeData := func(w http.ResponseWriter, status int, data interface{}) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{"data": data})
	}
	writeErr := func(w http.ResponseWriter, status int, code, msg string) {
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(map[string]interface{}{
			"error": map[string]string{"code": code, "message": msg},
		})
	}

	mux.HandleFunc("POST /api/v1/auth/login", func(w http.ResponseWriter, r *http.Request) {
		var body map[string]string
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body["username"] != "admin" || body["password"] != "admin123" {
			writeErr(w, http.StatusUnauthorized, "unauthorized", "invalid credentials")
			return
		}
		writeData(w, http.StatusOK, map[string]string{"token": "fake-jwt"})
	})

	mux.HandleFunc("GET /api/v1/authors", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusOK, []Author{{ID: 1, Name: "Frank Herbert", Bio: "sci-fi author"}})
	})
	mux.HandleFunc("GET /api/v1/authors/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("id") != "1" {
			writeErr(w, http.StatusNotFound, "not_found", "author not found")
			return
		}
		writeData(w, http.StatusOK, Author{ID: 1, Name: "Frank Herbert"})
	})
	mux.HandleFunc("POST /api/v1/authors", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusCreated, Author{ID: 2, Name: "Isaac Asimov"})
	})
	mux.HandleFunc("PUT /api/v1/authors/{id}", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusOK, Author{ID: 1, Name: "Frank Herbert Jr."})
	})
	mux.HandleFunc("DELETE /api/v1/authors/{id}", func(w http.ResponseWriter, r *http.Request) {
		if r.PathValue("id") == "404" {
			writeErr(w, http.StatusNotFound, "not_found", "author not found")
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("GET /api/v1/books", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusOK, []Book{{ID: 1, Title: "Dune", AuthorID: 1, TotalCopies: 3, AvailableCopies: 2}})
	})
	mux.HandleFunc("GET /api/v1/books/{id}", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusOK, Book{ID: 1, Title: "Dune", AuthorID: 1, TotalCopies: 3, AvailableCopies: 2})
	})
	mux.HandleFunc("POST /api/v1/books", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusCreated, Book{ID: 2, Title: "Foundation", AuthorID: 2, TotalCopies: 1, AvailableCopies: 1})
	})
	mux.HandleFunc("PUT /api/v1/books/{id}", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusOK, Book{ID: 1, Title: "Dune (revised)", AuthorID: 1, TotalCopies: 3, AvailableCopies: 2})
	})
	mux.HandleFunc("DELETE /api/v1/books/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /api/v1/books/{id}/loans", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusOK, []Loan{{ID: 1, BookID: 1, BorrowerID: 1, Status: "active"}})
	})

	mux.HandleFunc("GET /api/v1/borrowers", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusOK, []Borrower{{ID: 1, Name: "Ada Lovelace", Email: "ada@example.com"}})
	})
	mux.HandleFunc("GET /api/v1/borrowers/{id}", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusOK, Borrower{ID: 1, Name: "Ada Lovelace", Email: "ada@example.com"})
	})
	mux.HandleFunc("POST /api/v1/borrowers", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusCreated, Borrower{ID: 2, Name: "Alan Turing", Email: "alan@example.com"})
	})
	mux.HandleFunc("PUT /api/v1/borrowers/{id}", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusOK, Borrower{ID: 1, Name: "Ada Lovelace-Byron", Email: "ada@example.com"})
	})
	mux.HandleFunc("DELETE /api/v1/borrowers/{id}", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /api/v1/borrowers/{id}/loans", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusOK, []Loan{{ID: 1, BookID: 1, BorrowerID: 1, Status: "active"}})
	})

	mux.HandleFunc("GET /api/v1/loans", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusOK, []Loan{{ID: 1, BookID: 1, BorrowerID: 1, Status: "active"}})
	})
	mux.HandleFunc("GET /api/v1/loans/{id}", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusOK, Loan{ID: 1, BookID: 1, BorrowerID: 1, Status: "active"})
	})
	mux.HandleFunc("POST /api/v1/loans", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusCreated, Loan{ID: 2, BookID: 1, BorrowerID: 1, DueAt: "2026-08-22", Status: "active"})
	})
	mux.HandleFunc("POST /api/v1/loans/{id}/return", func(w http.ResponseWriter, r *http.Request) {
		writeData(w, http.StatusOK, Loan{ID: 1, BookID: 1, BorrowerID: 1, Status: "returned"})
	})

	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return srv
}

func TestClient_Login(t *testing.T) {
	c := NewClient(newFakeServer(t).URL, "")

	token, err := c.Login("admin", "admin123")
	if err != nil || token != "fake-jwt" {
		t.Fatalf("Login = %q, %v", token, err)
	}

	if _, err := c.Login("admin", "wrong"); err == nil {
		t.Error("expected an error for wrong credentials")
	}
}

func TestClient_AuthorsCRUD(t *testing.T) {
	c := NewClient(newFakeServer(t).URL, "")

	authors, err := c.ListAuthors()
	if err != nil || len(authors) != 1 || authors[0].Name != "Frank Herbert" {
		t.Fatalf("ListAuthors = %+v, %v", authors, err)
	}

	author, err := c.GetAuthor("1")
	if err != nil || author.Name != "Frank Herbert" {
		t.Fatalf("GetAuthor = %+v, %v", author, err)
	}
	if _, err := c.GetAuthor("999"); err == nil {
		t.Error("expected not-found error")
	}

	created, err := c.CreateAuthor("Isaac Asimov", "")
	if err != nil || created.ID != 2 {
		t.Fatalf("CreateAuthor = %+v, %v", created, err)
	}

	updated, err := c.UpdateAuthor("1", "Frank Herbert Jr.", "")
	if err != nil || updated.Name != "Frank Herbert Jr." {
		t.Fatalf("UpdateAuthor = %+v, %v", updated, err)
	}

	if err := c.DeleteAuthor("1"); err != nil {
		t.Fatalf("DeleteAuthor failed: %v", err)
	}
	if err := c.DeleteAuthor("404"); err == nil {
		t.Error("expected an error deleting a nonexistent author")
	}
}

func TestClient_BooksCRUD(t *testing.T) {
	c := NewClient(newFakeServer(t).URL, "")

	books, err := c.ListBooks()
	if err != nil || len(books) != 1 || books[0].Title != "Dune" {
		t.Fatalf("ListBooks = %+v, %v", books, err)
	}

	book, err := c.GetBook("1")
	if err != nil || book.Title != "Dune" {
		t.Fatalf("GetBook = %+v, %v", book, err)
	}

	created, err := c.CreateBook(Book{Title: "Foundation", AuthorID: 2, TotalCopies: 1})
	if err != nil || created.ID != 2 {
		t.Fatalf("CreateBook = %+v, %v", created, err)
	}

	updated, err := c.UpdateBook("1", Book{Title: "Dune (revised)", AuthorID: 1, TotalCopies: 3})
	if err != nil || updated.Title != "Dune (revised)" {
		t.Fatalf("UpdateBook = %+v, %v", updated, err)
	}

	if err := c.DeleteBook("1"); err != nil {
		t.Fatalf("DeleteBook failed: %v", err)
	}

	loans, err := c.ListBookLoans("1")
	if err != nil || len(loans) != 1 {
		t.Fatalf("ListBookLoans = %+v, %v", loans, err)
	}
}

func TestClient_BorrowersCRUD(t *testing.T) {
	c := NewClient(newFakeServer(t).URL, "")

	borrowers, err := c.ListBorrowers()
	if err != nil || len(borrowers) != 1 || borrowers[0].Name != "Ada Lovelace" {
		t.Fatalf("ListBorrowers = %+v, %v", borrowers, err)
	}

	borrower, err := c.GetBorrower("1")
	if err != nil || borrower.Email != "ada@example.com" {
		t.Fatalf("GetBorrower = %+v, %v", borrower, err)
	}

	created, err := c.CreateBorrower("Alan Turing", "alan@example.com", "")
	if err != nil || created.ID != 2 {
		t.Fatalf("CreateBorrower = %+v, %v", created, err)
	}

	updated, err := c.UpdateBorrower("1", "Ada Lovelace-Byron", "ada@example.com", "")
	if err != nil || updated.Name != "Ada Lovelace-Byron" {
		t.Fatalf("UpdateBorrower = %+v, %v", updated, err)
	}

	if err := c.DeleteBorrower("1"); err != nil {
		t.Fatalf("DeleteBorrower failed: %v", err)
	}

	loans, err := c.ListBorrowerLoans("1")
	if err != nil || len(loans) != 1 {
		t.Fatalf("ListBorrowerLoans = %+v, %v", loans, err)
	}
}

func TestClient_LoansFlow(t *testing.T) {
	c := NewClient(newFakeServer(t).URL, "")

	loans, err := c.ListLoans()
	if err != nil || len(loans) != 1 {
		t.Fatalf("ListLoans = %+v, %v", loans, err)
	}

	loan, err := c.GetLoan("1")
	if err != nil || loan.Status != "active" {
		t.Fatalf("GetLoan = %+v, %v", loan, err)
	}

	borrowed, err := c.Borrow(1, 1, 14)
	if err != nil || borrowed.ID != 2 {
		t.Fatalf("Borrow = %+v, %v", borrowed, err)
	}

	returned, err := c.Return("1")
	if err != nil || returned.Status != "returned" {
		t.Fatalf("Return = %+v, %v", returned, err)
	}
}

func TestTruncate(t *testing.T) {
	if got := truncate("short", 10); got != "short" {
		t.Errorf("truncate should not touch strings under the limit, got %q", got)
	}
	if got := truncate("this is a long string", 10); got != "this is a…" {
		t.Errorf("unexpected truncation: %q", got)
	}
}

func TestPrintJSON(t *testing.T) {
	if err := printJSON(map[string]int{"a": 1}); err != nil {
		t.Errorf("printJSON failed: %v", err)
	}
}

func TestEnvOr(t *testing.T) {
	t.Setenv("CLI_TEST_VAR", "")
	if got := envOr("CLI_TEST_VAR", "default"); got != "default" {
		t.Errorf("expected default for unset var, got %q", got)
	}
	t.Setenv("CLI_TEST_VAR", "set")
	if got := envOr("CLI_TEST_VAR", "default"); got != "set" {
		t.Errorf("expected env value, got %q", got)
	}
}
