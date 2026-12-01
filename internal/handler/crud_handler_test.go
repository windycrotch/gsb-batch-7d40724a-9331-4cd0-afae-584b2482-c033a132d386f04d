package handler_test

import (
	"encoding/json"
	"net/http"
	"testing"
)

func createTestAuthor(t *testing.T, r http.Handler, token, name string) int64 {
	t.Helper()
	rr := doRequest(t, r, http.MethodPost, "/api/v1/authors", token, map[string]any{"name": name})
	if rr.Code != http.StatusCreated {
		t.Fatalf("create author failed: %d %s", rr.Code, rr.Body.String())
	}
	var env struct {
		Data struct {
			ID int64 `json:"id"`
		} `json:"data"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &env)
	return env.Data.ID
}

func createTestBook(t *testing.T, r http.Handler, token string, authorID int64, title string) int64 {
	t.Helper()
	rr := doRequest(t, r, http.MethodPost, "/api/v1/books", token, map[string]any{"title": title, "authorId": authorID, "totalCopies": 1})
	if rr.Code != http.StatusCreated {
		t.Fatalf("create book failed: %d %s", rr.Code, rr.Body.String())
	}
	var env struct {
		Data struct {
			ID int64 `json:"id"`
		} `json:"data"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &env)
	return env.Data.ID
}

func createTestBorrower(t *testing.T, r http.Handler, token, name, email string) int64 {
	t.Helper()
	rr := doRequest(t, r, http.MethodPost, "/api/v1/borrowers", token, map[string]any{"name": name, "email": email})
	if rr.Code != http.StatusCreated {
		t.Fatalf("create borrower failed: %d %s", rr.Code, rr.Body.String())
	}
	var env struct {
		Data struct {
			ID int64 `json:"id"`
		} `json:"data"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &env)
	return env.Data.ID
}

func TestAuthorHandlers_GetListUpdate(t *testing.T) {
	r := newTestRouter(t)
	token := login(t, r)
	id := createTestAuthor(t, r, token, "Isaac Asimov")

	if rr := doRequest(t, r, http.MethodGet, "/api/v1/authors/"+itoa(id), "", nil); rr.Code != http.StatusOK {
		t.Errorf("GetAuthor: expected 200, got %d: %s", rr.Code, rr.Body.String())
	}
	if rr := doRequest(t, r, http.MethodGet, "/api/v1/authors/999999", "", nil); rr.Code != http.StatusNotFound {
		t.Errorf("GetAuthor (missing): expected 404, got %d", rr.Code)
	}
	if rr := doRequest(t, r, http.MethodGet, "/api/v1/authors", "", nil); rr.Code != http.StatusOK {
		t.Errorf("ListAuthors: expected 200, got %d: %s", rr.Code, rr.Body.String())
	}

	rr := doRequest(t, r, http.MethodPut, "/api/v1/authors/"+itoa(id), token, map[string]any{"name": "Isaac Asimov Jr."})
	if rr.Code != http.StatusOK {
		t.Fatalf("UpdateAuthor: expected 200, got %d: %s", rr.Code, rr.Body.String())
	}
	rr = doRequest(t, r, http.MethodGet, "/api/v1/authors/"+itoa(id), "", nil)
	var got struct {
		Data struct {
			Name string `json:"name"`
		} `json:"data"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &got)
	if got.Data.Name != "Isaac Asimov Jr." {
		t.Errorf("expected the update to persist, got %+v", got.Data)
	}

	if rr := doRequest(t, r, http.MethodPut, "/api/v1/authors/999999", token, map[string]any{"name": "Ghost"}); rr.Code != http.StatusNotFound {
		t.Errorf("UpdateAuthor (missing): expected 404, got %d", rr.Code)
	}
	if rr := doRequest(t, r, http.MethodPut, "/api/v1/authors/"+itoa(id), "", map[string]any{"name": "No Auth"}); rr.Code != http.StatusUnauthorized {
		t.Errorf("UpdateAuthor (no token): expected 401, got %d", rr.Code)
	}
}

func TestBookHandlers_GetUpdateDeleteAndLoans(t *testing.T) {
	r := newTestRouter(t)
	token := login(t, r)
	authorID := createTestAuthor(t, r, token, "Author")
	bookID := createTestBook(t, r, token, authorID, "Original Title")

	if rr := doRequest(t, r, http.MethodGet, "/api/v1/books/"+itoa(bookID), "", nil); rr.Code != http.StatusOK {
		t.Errorf("GetBook: expected 200, got %d", rr.Code)
	}
	if rr := doRequest(t, r, http.MethodGet, "/api/v1/books/999999", "", nil); rr.Code != http.StatusNotFound {
		t.Errorf("GetBook (missing): expected 404, got %d", rr.Code)
	}

	rr := doRequest(t, r, http.MethodPut, "/api/v1/books/"+itoa(bookID), token, map[string]any{
		"title": "New Title", "authorId": authorID, "totalCopies": 2,
	})
	if rr.Code != http.StatusOK {
		t.Fatalf("UpdateBook: expected 200, got %d: %s", rr.Code, rr.Body.String())
	}

	if rr := doRequest(t, r, http.MethodGet, "/api/v1/books/"+itoa(bookID)+"/loans", "", nil); rr.Code != http.StatusOK {
		t.Errorf("ListBookLoans: expected 200, got %d: %s", rr.Code, rr.Body.String())
	}

	if rr := doRequest(t, r, http.MethodDelete, "/api/v1/books/"+itoa(bookID), token, nil); rr.Code != http.StatusNoContent {
		t.Errorf("DeleteBook: expected 204, got %d: %s", rr.Code, rr.Body.String())
	}
	if rr := doRequest(t, r, http.MethodGet, "/api/v1/books/"+itoa(bookID), "", nil); rr.Code != http.StatusNotFound {
		t.Errorf("GetBook after delete: expected 404, got %d", rr.Code)
	}
	if rr := doRequest(t, r, http.MethodDelete, "/api/v1/books/999999", token, nil); rr.Code != http.StatusNotFound {
		t.Errorf("DeleteBook (missing): expected 404, got %d", rr.Code)
	}
}

func TestBorrowerHandlers_GetListUpdateDelete(t *testing.T) {
	r := newTestRouter(t)
	token := login(t, r)
	id := createTestBorrower(t, r, token, "Chani", "chani@arrakis.example")

	if rr := doRequest(t, r, http.MethodGet, "/api/v1/borrowers/"+itoa(id), "", nil); rr.Code != http.StatusOK {
		t.Errorf("GetBorrower: expected 200, got %d", rr.Code)
	}
	if rr := doRequest(t, r, http.MethodGet, "/api/v1/borrowers", "", nil); rr.Code != http.StatusOK {
		t.Errorf("ListBorrowers: expected 200, got %d", rr.Code)
	}
	if rr := doRequest(t, r, http.MethodGet, "/api/v1/borrowers/"+itoa(id)+"/loans", "", nil); rr.Code != http.StatusOK {
		t.Errorf("ListBorrowerLoans: expected 200, got %d", rr.Code)
	}

	rr := doRequest(t, r, http.MethodPut, "/api/v1/borrowers/"+itoa(id), token, map[string]any{"name": "Sayyadina", "email": "chani@arrakis.example"})
	if rr.Code != http.StatusOK {
		t.Fatalf("UpdateBorrower: expected 200, got %d: %s", rr.Code, rr.Body.String())
	}

	if rr := doRequest(t, r, http.MethodDelete, "/api/v1/borrowers/"+itoa(id), token, nil); rr.Code != http.StatusNoContent {
		t.Errorf("DeleteBorrower: expected 204, got %d: %s", rr.Code, rr.Body.String())
	}
	if rr := doRequest(t, r, http.MethodGet, "/api/v1/borrowers/"+itoa(id), "", nil); rr.Code != http.StatusNotFound {
		t.Errorf("GetBorrower after delete: expected 404, got %d", rr.Code)
	}
}

func TestLoanHandlers_GetAndList(t *testing.T) {
	r := newTestRouter(t)
	token := login(t, r)
	authorID := createTestAuthor(t, r, token, "Author")
	bookID := createTestBook(t, r, token, authorID, "Book")
	borrowerID := createTestBorrower(t, r, token, "Borrower", "borrower@example.com")

	rr := doRequest(t, r, http.MethodPost, "/api/v1/loans", token, map[string]any{"bookId": bookID, "borrowerId": borrowerID})
	if rr.Code != http.StatusCreated {
		t.Fatalf("borrow failed: %d %s", rr.Code, rr.Body.String())
	}
	var loanEnv struct {
		Data struct {
			ID int64 `json:"id"`
		} `json:"data"`
	}
	_ = json.Unmarshal(rr.Body.Bytes(), &loanEnv)

	if rr := doRequest(t, r, http.MethodGet, "/api/v1/loans/"+itoa(loanEnv.Data.ID), "", nil); rr.Code != http.StatusOK {
		t.Errorf("GetLoan: expected 200, got %d", rr.Code)
	}
	if rr := doRequest(t, r, http.MethodGet, "/api/v1/loans/999999", "", nil); rr.Code != http.StatusNotFound {
		t.Errorf("GetLoan (missing): expected 404, got %d", rr.Code)
	}
	if rr := doRequest(t, r, http.MethodGet, "/api/v1/loans?status=active", "", nil); rr.Code != http.StatusOK {
		t.Errorf("ListLoans: expected 200, got %d", rr.Code)
	}
	if rr := doRequest(t, r, http.MethodGet, "/api/v1/loans?bookId="+itoa(bookID)+"&borrowerId="+itoa(borrowerID), "", nil); rr.Code != http.StatusOK {
		t.Errorf("ListLoans (filtered): expected 200, got %d", rr.Code)
	}
}

func TestPathID_InvalidRejected(t *testing.T) {
	r := newTestRouter(t)
	if rr := doRequest(t, r, http.MethodGet, "/api/v1/authors/not-a-number", "", nil); rr.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for a non-numeric path ID, got %d", rr.Code)
	}
	if rr := doRequest(t, r, http.MethodGet, "/api/v1/authors/-5", "", nil); rr.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for a negative path ID, got %d", rr.Code)
	}
}

func TestDecodeAndValidate_RejectsUnknownFields(t *testing.T) {
	r := newTestRouter(t)
	token := login(t, r)
	rr := doRequest(t, r, http.MethodPost, "/api/v1/authors", token, map[string]any{"name": "OK", "unexpectedField": "x"})
	if rr.Code != http.StatusBadRequest {
		t.Errorf("expected 400 for an unknown JSON field, got %d: %s", rr.Code, rr.Body.String())
	}
}
