package handler_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"Library-Management-Backend/internal/models"
	"Library-Management-Backend/internal/repository"
)

// These tests drive the real HTTP router (real middleware, real SQLite)
// with concurrent and retried requests, and assert the accounting
// invariants the borrow/return endpoints must preserve:
//
//	available_copies == total_copies - (loans with returned_at IS NULL)
//
// at every observation point. assertLedgerInvariant centralizes that
// check so every test applies the same definition.

// assertLedgerInvariant reads the book's copy counts and its outstanding
// (not-yet-returned) loan count and fails if they disagree, or if the
// counts fall outside [0, total].
func assertLedgerInvariant(t *testing.T, store *repository.Store, bookID int64) {
	t.Helper()
	ctx := context.Background()

	book, err := store.Books.GetByID(ctx, bookID)
	if err != nil {
		t.Fatalf("read book %d: %v", bookID, err)
	}

	active, _, err := store.Loans.List(ctx, repository.LoanFilter{BookID: bookID, Status: models.LoanStatusActive}, 100, 0)
	if err != nil {
		t.Fatalf("list active loans for book %d: %v", bookID, err)
	}
	overdue, _, err := store.Loans.List(ctx, repository.LoanFilter{BookID: bookID, Status: models.LoanStatusOverdue}, 100, 0)
	if err != nil {
		t.Fatalf("list overdue loans for book %d: %v", bookID, err)
	}
	outstanding := len(active) + len(overdue)

	if book.AvailableCopies < 0 {
		t.Errorf("book %d: available copies went negative (%d)", bookID, book.AvailableCopies)
	}
	if book.AvailableCopies > book.TotalCopies {
		t.Errorf("book %d: available copies (%d) exceeded total copies (%d)", bookID, book.AvailableCopies, book.TotalCopies)
	}
	if got, want := book.AvailableCopies, book.TotalCopies-outstanding; got != want {
		t.Errorf("book %d: available_copies=%d but total_copies(%d) - outstanding loans(%d) = %d",
			bookID, got, book.TotalCopies, outstanding, want)
	}
}

// doPostWithKey fires a POST with an optional Idempotency-Key header.
func doPostWithKey(t *testing.T, r http.Handler, path, token string, body any, key string) *httptest.ResponseRecorder {
	t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			t.Fatalf("encode body: %v", err)
		}
	}
	req := httptest.NewRequest(http.MethodPost, path, &buf)
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if key != "" {
		req.Header.Set("Idempotency-Key", key)
	}
	rr := httptest.NewRecorder()
	r.ServeHTTP(rr, req)
	return rr
}

// loanEnvelope is the subset of the loan JSON these invariant tests care
// about.
type loanEnvelope struct {
	ID         int64  `json:"id"`
	BookID     int64  `json:"bookId"`
	Status     string `json:"status"`
	ReturnedAt string `json:"returnedAt"`
}

func decodeLoan(t *testing.T, rr *httptest.ResponseRecorder) loanEnvelope {
	t.Helper()
	var env struct {
		Data loanEnvelope `json:"data"`
	}
	if err := json.Unmarshal(rr.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode loan response (%d %s): %v", rr.Code, rr.Body.String(), err)
	}
	return env.Data
}

// runConcurrently launches n copies of fn at the same instant and returns
// each response's status code and body.
func runConcurrently(n int, fn func() *httptest.ResponseRecorder) (codes []int, bodies [][]byte) {
	var (
		wg        sync.WaitGroup
		mu        sync.Mutex
		start     = make(chan struct{})
		codesOut  = make([]int, 0, n)
		bodiesOut = make([][]byte, 0, n)
	)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			rr := fn()
			mu.Lock()
			codesOut = append(codesOut, rr.Code)
			bodiesOut = append(bodiesOut, rr.Body.Bytes())
			mu.Unlock()
		}()
	}
	close(start)
	wg.Wait()
	return codesOut, bodiesOut
}

func countCode(codes []int, want int) int {
	n := 0
	for _, c := range codes {
		if c == want {
			n++
		}
	}
	return n
}

// uniqueEmail returns a distinct, valid address per index so each race
// participant is a separate borrower (email is UNIQUE).
func uniqueEmail(i int) string {
	return fmt.Sprintf("racer-%d@example.com", i)
}

// createBookWithCopies creates a book through the public API with an
// explicit copy count (createTestBook always uses one copy).
func createBookWithCopies(t *testing.T, r http.Handler, token string, authorID int64, title string, copies int) int64 {
	t.Helper()
	rr := doRequest(t, r, http.MethodPost, "/api/v1/books", token, map[string]any{
		"title": title, "authorId": authorID, "totalCopies": copies,
	})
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

// activeLoanIDs lists the outstanding loan IDs for a book straight from the
// repository, used to target return requests at the real loan.
func activeLoanIDs(t *testing.T, store *repository.Store, bookID int64) []int64 {
	t.Helper()
	loans, _, err := store.Loans.List(context.Background(), repository.LoanFilter{BookID: bookID, Status: models.LoanStatusActive}, 100, 0)
	if err != nil {
		t.Fatalf("list active loans: %v", err)
	}
	ids := make([]int64, len(loans))
	for i, l := range loans {
		ids[i] = l.ID
	}
	return ids
}

// TestBorrow_LastCopyRace_ExactlyOneWins is the headline concurrency case:
// many borrowers race for the single copy of a title. Exactly one request
// may succeed; the rest must get 409; and the ledger must show one
// outstanding loan with zero available copies — never a negative count or
// two loans for one copy.
func TestBorrow_LastCopyRace_ExactlyOneWins(t *testing.T) {
	r, store := newTestRouterWithStore(t)
	token := login(t, r)
	authorID := createTestAuthor(t, r, token, "Race Author")
	bookID := createTestBook(t, r, token, authorID, "Last Copy") // totalCopies=1

	borrowers := make([]int64, 0, 8)
	for i := 0; i < 8; i++ {
		borrowers = append(borrowers, createTestBorrower(t, r, token, "Racer", uniqueEmail(i)))
	}

	type result struct {
		code int
		body string
	}
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		results = make([]result, 0, len(borrowers))
		start   = make(chan struct{})
	)
	for _, bid := range borrowers {
		wg.Add(1)
		go func(borrowerID int64) {
			defer wg.Done()
			<-start
			rr := doPostWithKey(t, r, "/api/v1/loans", token,
				map[string]any{"bookId": bookID, "borrowerId": borrowerID}, "")
			mu.Lock()
			results = append(results, result{code: rr.Code, body: rr.Body.String()})
			mu.Unlock()
		}(bid)
	}
	close(start)
	wg.Wait()

	created, conflicts := 0, 0
	for _, res := range results {
		switch res.code {
		case http.StatusCreated:
			created++
		case http.StatusConflict:
			conflicts++
		default:
			t.Errorf("unexpected status %d: %s", res.code, res.body)
		}
	}
	if created != 1 {
		t.Errorf("expected exactly 1 successful borrow, got %d", created)
	}
	if conflicts != len(borrowers)-1 {
		t.Errorf("expected %d conflicts, got %d", len(borrowers)-1, conflicts)
	}

	assertLedgerInvariant(t, store, bookID)
	if book, _ := store.Books.GetByID(context.Background(), bookID); book.AvailableCopies != 0 {
		t.Errorf("expected 0 available copies after the race, got %d", book.AvailableCopies)
	}
}

// TestBorrow_DuplicateIdempotencyKey_AppliesOnce retries the same borrow
// with one Idempotency-Key: the first is applied, every replay returns the
// same loan at the same status, and the copy is decremented exactly once.
func TestBorrow_DuplicateIdempotencyKey_AppliesOnce(t *testing.T) {
	r, store := newTestRouterWithStore(t)
	token := login(t, r)
	authorID := createTestAuthor(t, r, token, "Idem Author")
	bookID := createTestBook(t, r, token, authorID, "Idem Book") // 1 copy
	borrowerID := createTestBorrower(t, r, token, "Idem Borrower", "idem@example.com")

	body := map[string]any{"bookId": bookID, "borrowerId": borrowerID}
	first := doPostWithKey(t, r, "/api/v1/loans", token, body, "borrow-key-1")
	if first.Code != http.StatusCreated {
		t.Fatalf("first borrow: expected 201, got %d: %s", first.Code, first.Body.String())
	}
	firstLoan := decodeLoan(t, first)

	for i := 0; i < 3; i++ {
		rr := doPostWithKey(t, r, "/api/v1/loans", token, body, "borrow-key-1")
		if rr.Code != http.StatusCreated {
			t.Errorf("duplicate %d: expected 201 replay, got %d: %s", i, rr.Code, rr.Body.String())
		}
		if got := decodeLoan(t, rr); got.ID != firstLoan.ID {
			t.Errorf("duplicate %d: expected replay of loan %d, got %d", i, firstLoan.ID, got.ID)
		}
	}

	assertLedgerInvariant(t, store, bookID)
	if _, total, err := store.Loans.List(context.Background(), repository.LoanFilter{BookID: bookID}, 100, 0); err != nil {
		t.Fatalf("list loans: %v", err)
	} else if total != 1 {
		t.Errorf("expected exactly 1 loan row after duplicate submissions, got %d", total)
	}
}

// TestBorrow_DuplicateRequestIDInBody_AppliesOnce covers the alternative
// carrier: the requestId field in the JSON body.
func TestBorrow_DuplicateRequestIDInBody_AppliesOnce(t *testing.T) {
	r, store := newTestRouterWithStore(t)
	token := login(t, r)
	authorID := createTestAuthor(t, r, token, "Body Author")
	bookID := createTestBook(t, r, token, authorID, "Body Book")
	borrowerID := createTestBorrower(t, r, token, "Body Borrower", "body@example.com")

	body := map[string]any{"bookId": bookID, "borrowerId": borrowerID, "requestId": "body-req-1"}
	first := doRequest(t, r, http.MethodPost, "/api/v1/loans", token, body)
	if first.Code != http.StatusCreated {
		t.Fatalf("first borrow: expected 201, got %d: %s", first.Code, first.Body.String())
	}
	firstLoan := decodeLoan(t, first)

	second := doRequest(t, r, http.MethodPost, "/api/v1/loans", token, body)
	if second.Code != http.StatusCreated {
		t.Errorf("duplicate borrow: expected 201 replay, got %d: %s", second.Code, second.Body.String())
	}
	if got := decodeLoan(t, second); got.ID != firstLoan.ID {
		t.Errorf("expected replay of loan %d, got %d", firstLoan.ID, got.ID)
	}

	assertLedgerInvariant(t, store, bookID)
}

// TestBorrow_DuplicateKey_ConcurrentDelivery lets several identical
// borrow requests (same idempotency key) hit the server simultaneously,
// reproducing a client that timed out and retried while the original was
// still in flight. Exactly one loan may result.
func TestBorrow_DuplicateKey_ConcurrentDelivery(t *testing.T) {
	r, store := newTestRouterWithStore(t)
	token := login(t, r)
	authorID := createTestAuthor(t, r, token, "Concurrent Idem Author")
	bookID := createTestBook(t, r, token, authorID, "Concurrent Idem Book")
	borrowerID := createTestBorrower(t, r, token, "Concurrent Borrower", "concurrent@example.com")

	body := map[string]any{"bookId": bookID, "borrowerId": borrowerID}
	codes, bodies := runConcurrently(8, func() *httptest.ResponseRecorder {
		return doPostWithKey(t, r, "/api/v1/loans", token, body, "dup-concurrent-key")
	})

	if got := countCode(codes, http.StatusCreated); got != len(codes) {
		t.Errorf("expected all %d same-key requests to succeed with 201, got codes %v; bodies %q",
			len(codes), codes, bodies)
	}

	// All successful replays must reference the same loan.
	var env struct {
		Data loanEnvelope `json:"data"`
	}
	if err := json.Unmarshal(bodies[0], &env); err != nil {
		t.Fatalf("decode first body: %v", err)
	}
	firstID := env.Data.ID
	for i, b := range bodies[1:] {
		var e2 struct {
			Data loanEnvelope `json:"data"`
		}
		if err := json.Unmarshal(b, &e2); err != nil {
			t.Fatalf("decode body %d: %v", i+1, err)
		}
		if e2.Data.ID != firstID {
			t.Errorf("body %d: expected same loan %d, got %d", i+1, firstID, e2.Data.ID)
		}
	}

	assertLedgerInvariant(t, store, bookID)
	if book, _ := store.Books.GetByID(context.Background(), bookID); book.AvailableCopies != book.TotalCopies-1 {
		t.Errorf("expected exactly one copy claimed, got %d available of %d", book.AvailableCopies, book.TotalCopies)
	}
}

// TestBorrow_KeyReusedForDifferentRequest_Rejected ensures a key can't be
// silently aliased to a different book: the fingerprint mismatch is a
// conflict, and the second request neither succeeds nor changes counts.
func TestBorrow_KeyReusedForDifferentRequest_Rejected(t *testing.T) {
	r, store := newTestRouterWithStore(t)
	token := login(t, r)
	authorID := createTestAuthor(t, r, token, "Mismatch Author")
	bookA := createTestBook(t, r, token, authorID, "Mismatch A")
	bookB := createTestBook(t, r, token, authorID, "Mismatch B")
	borrowerID := createTestBorrower(t, r, token, "Mismatch Borrower", "mismatch@example.com")

	first := doPostWithKey(t, r, "/api/v1/loans", token,
		map[string]any{"bookId": bookA, "borrowerId": borrowerID}, "shared-key")
	if first.Code != http.StatusCreated {
		t.Fatalf("first borrow: expected 201, got %d: %s", first.Code, first.Body.String())
	}

	second := doPostWithKey(t, r, "/api/v1/loans", token,
		map[string]any{"bookId": bookB, "borrowerId": borrowerID}, "shared-key")
	if second.Code != http.StatusConflict {
		t.Errorf("expected 409 for key reuse with different args, got %d: %s", second.Code, second.Body.String())
	}

	assertLedgerInvariant(t, store, bookA)
	assertLedgerInvariant(t, store, bookB)
	if book, _ := store.Books.GetByID(context.Background(), bookB); book.AvailableCopies != book.TotalCopies {
		t.Errorf("book B should be untouched, got %d available of %d", book.AvailableCopies, book.TotalCopies)
	}
}

// TestBorrow_NoCopiesFailure_IsReplayedNotRetried records a legitimate 409
// (no copies) against an idempotency key. A retry with the same key must
// return that same 409 — even after availability recovers — and the failed
// first attempt must have left the counts untouched.
func TestBorrow_NoCopiesFailure_IsReplayedNotRetried(t *testing.T) {
	r, store := newTestRouterWithStore(t)
	token := login(t, r)
	authorID := createTestAuthor(t, r, token, "NoCopy Author")
	bookID := createTestBook(t, r, token, authorID, "NoCopy Book") // 1 copy
	borrowerA := createTestBorrower(t, r, token, "Borrower A", "a-nocopy@example.com")
	borrowerB := createTestBorrower(t, r, token, "Borrower B", "b-nocopy@example.com")

	if rr := doRequest(t, r, http.MethodPost, "/api/v1/loans", token,
		map[string]any{"bookId": bookID, "borrowerId": borrowerA}); rr.Code != http.StatusCreated {
		t.Fatalf("first borrow: expected 201, got %d: %s", rr.Code, rr.Body.String())
	}

	body := map[string]any{"bookId": bookID, "borrowerId": borrowerB}
	first := doPostWithKey(t, r, "/api/v1/loans", token, body, "nocopy-key")
	if first.Code != http.StatusConflict {
		t.Fatalf("expected 409 when no copies remain, got %d: %s", first.Code, first.Body.String())
	}

	// Return the copy, then replay the failed request with the same key.
	// Were the failure not recorded, this would now succeed and take the
	// freed copy — the retry must instead reproduce the original 409.
	ids := activeLoanIDs(t, store, bookID)
	if len(ids) != 1 {
		t.Fatalf("expected one active loan, got %v", ids)
	}
	if rr := doPostWithKey(t, r, "/api/v1/loans/"+itoa(ids[0])+"/return", token, nil, "return-a-key"); rr.Code != http.StatusOK {
		t.Fatalf("return failed: %d %s", rr.Code, rr.Body.String())
	}

	replay := doPostWithKey(t, r, "/api/v1/loans", token, body, "nocopy-key")
	if replay.Code != http.StatusConflict {
		t.Errorf("expected the recorded 409 to replay, got %d: %s", replay.Code, replay.Body.String())
	}

	assertLedgerInvariant(t, store, bookID)
	if book, _ := store.Books.GetByID(context.Background(), bookID); book.AvailableCopies != book.TotalCopies {
		t.Errorf("expected the copy to remain available after replay, got %d of %d", book.AvailableCopies, book.TotalCopies)
	}
}

// TestReturn_ConcurrentSameLoan_ExactlyOneCredits has several returns of
// the same loan arrive at once: exactly one applies, the rest conflict,
// and available_copies increases by exactly one.
func TestReturn_ConcurrentSameLoan_ExactlyOneCredits(t *testing.T) {
	r, store := newTestRouterWithStore(t)
	token := login(t, r)
	authorID := createTestAuthor(t, r, token, "Return Race Author")
	bookID := createTestBook(t, r, token, authorID, "Return Race Book") // 1 copy
	borrowerID := createTestBorrower(t, r, token, "Return Racer", "return-racer@example.com")

	if rr := doRequest(t, r, http.MethodPost, "/api/v1/loans", token,
		map[string]any{"bookId": bookID, "borrowerId": borrowerID}); rr.Code != http.StatusCreated {
		t.Fatalf("borrow: expected 201, got %d: %s", rr.Code, rr.Body.String())
	}
	ids := activeLoanIDs(t, store, bookID)
	if len(ids) != 1 {
		t.Fatalf("expected one active loan, got %v", ids)
	}
	loanID := ids[0]

	codes, _ := runConcurrently(8, func() *httptest.ResponseRecorder {
		return doRequest(t, r, http.MethodPost, "/api/v1/loans/"+itoa(loanID)+"/return", token, nil)
	})

	if got := countCode(codes, http.StatusOK); got != 1 {
		t.Errorf("expected exactly 1 successful return, got %d of %d (%v)", got, len(codes), codes)
	}
	if got := countCode(codes, http.StatusConflict); got != len(codes)-1 {
		t.Errorf("expected %d conflicts on the losing returns, got %d (%v)", len(codes)-1, got, codes)
	}

	assertLedgerInvariant(t, store, bookID)
	if book, _ := store.Books.GetByID(context.Background(), bookID); book.AvailableCopies != book.TotalCopies {
		t.Errorf("expected all %d copies available after a single credited return, got %d", book.TotalCopies, book.AvailableCopies)
	}
}

// TestReturn_DuplicateIdempotencyKey_AppliesOnce replays a single return
// with the same key: the loan is returned once, the copy credited once, and
// every replay returns the same already-returned loan.
func TestReturn_DuplicateIdempotencyKey_AppliesOnce(t *testing.T) {
	r, store := newTestRouterWithStore(t)
	token := login(t, r)
	authorID := createTestAuthor(t, r, token, "Return Idem Author")
	bookID := createTestBook(t, r, token, authorID, "Return Idem Book")
	borrowerID := createTestBorrower(t, r, token, "Return Idem Borrower", "return-idem@example.com")

	rr := doRequest(t, r, http.MethodPost, "/api/v1/loans", token,
		map[string]any{"bookId": bookID, "borrowerId": borrowerID})
	if rr.Code != http.StatusCreated {
		t.Fatalf("borrow: expected 201, got %d: %s", rr.Code, rr.Body.String())
	}
	loan := decodeLoan(t, rr)

	first := doPostWithKey(t, r, "/api/v1/loans/"+itoa(loan.ID)+"/return", token, nil, "return-key-1")
	if first.Code != http.StatusOK {
		t.Fatalf("first return: expected 200, got %d: %s", first.Code, first.Body.String())
	}

	for i := 0; i < 3; i++ {
		replay := doPostWithKey(t, r, "/api/v1/loans/"+itoa(loan.ID)+"/return", token, nil, "return-key-1")
		if replay.Code != http.StatusOK {
			t.Errorf("duplicate %d: expected 200 replay, got %d: %s", i, replay.Code, replay.Body.String())
		}
		if got := decodeLoan(t, replay); got.Status != "returned" || got.ID != loan.ID {
			t.Errorf("duplicate %d: expected replay of returned loan %d, got %+v", i, loan.ID, got)
		}
	}

	assertLedgerInvariant(t, store, bookID)
	if book, _ := store.Books.GetByID(context.Background(), bookID); book.AvailableCopies != book.TotalCopies {
		t.Errorf("expected %d available after idempotent return, got %d", book.TotalCopies, book.AvailableCopies)
	}
}

// TestReturn_AlreadyReturnedWithoutKey_Conflicts preserves the pre-existing
// behaviour: a second return with no idempotency key fails with 409 and
// does not credit the copy again.
func TestReturn_AlreadyReturnedWithoutKey_Conflicts(t *testing.T) {
	r, store := newTestRouterWithStore(t)
	token := login(t, r)
	authorID := createTestAuthor(t, r, token, "Double Return Author")
	bookID := createTestBook(t, r, token, authorID, "Double Return Book")
	borrowerID := createTestBorrower(t, r, token, "Double Borrower", "double@example.com")

	rr := doRequest(t, r, http.MethodPost, "/api/v1/loans", token,
		map[string]any{"bookId": bookID, "borrowerId": borrowerID})
	if rr.Code != http.StatusCreated {
		t.Fatalf("borrow: expected 201, got %d: %s", rr.Code, rr.Body.String())
	}
	loan := decodeLoan(t, rr)

	if first := doRequest(t, r, http.MethodPost, "/api/v1/loans/"+itoa(loan.ID)+"/return", token, nil); first.Code != http.StatusOK {
		t.Fatalf("first return: expected 200, got %d: %s", first.Code, first.Body.String())
	}
	if second := doRequest(t, r, http.MethodPost, "/api/v1/loans/"+itoa(loan.ID)+"/return", token, nil); second.Code != http.StatusConflict {
		t.Errorf("second return: expected 409, got %d: %s", second.Code, second.Body.String())
	}

	assertLedgerInvariant(t, store, bookID)
}

// TestListStatusFilters_MatchLedger checks the read side of the invariant:
// for a book with an active, an overdue, and a returned loan, each status
// filter contains exactly the loans whose returned_at/due_at agree with it —
// returned loans never appear in active, and a not-yet-returned, not-yet-
// due loan never appears in overdue.
func TestListStatusFilters_MatchLedger(t *testing.T) {
	r, store := newTestRouterWithStore(t)
	ctx := context.Background()
	token := login(t, r)
	authorID := createTestAuthor(t, r, token, "Filter Author")
	bookID := createBookWithCopies(t, r, token, authorID, "Filter Book", 3)
	borrowerID := createTestBorrower(t, r, token, "Filter Borrower", "filter@example.com")

	// One loan through the real API (active, not yet due).
	if rr := doRequest(t, r, http.MethodPost, "/api/v1/loans", token,
		map[string]any{"bookId": bookID, "borrowerId": borrowerID}); rr.Code != http.StatusCreated {
		t.Fatalf("borrow: expected 201, got %d: %s", rr.Code, rr.Body.String())
	}

	// One overdue loan and one returned loan seeded through the repository
	// (the API refuses to create a backdated or pre-returned loan by
	// design), each also claiming the copy it holds.
	now := time.Now().UTC()
	overdue := &models.Loan{BookID: bookID, BorrowerID: borrowerID, BorrowedAt: now.Add(-48 * time.Hour), DueAt: now.Add(-time.Hour)}
	if err := store.Loans.Create(ctx, overdue); err != nil {
		t.Fatalf("seed overdue loan: %v", err)
	}
	if err := store.Books.DecrementAvailable(ctx, bookID); err != nil {
		t.Fatalf("decrement for overdue: %v", err)
	}
	returnedAt := now
	returned := &models.Loan{BookID: bookID, BorrowerID: borrowerID, BorrowedAt: now.Add(-72 * time.Hour), DueAt: now.Add(-48 * time.Hour), ReturnedAt: &returnedAt}
	if err := store.Loans.Create(ctx, returned); err != nil {
		t.Fatalf("seed returned loan: %v", err)
	}
	// Seed it directly as returned: Create() doesn't accept returned_at,
	// so insert then mark it. Because it never held a copy (created with
	// returned_at set), no availability is credited for it here, keeping
	// available_copies == total_copies - outstanding consistent.
	if err := store.Loans.MarkReturned(ctx, returned.ID, returnedAt); err != nil {
		t.Fatalf("mark seeded loan returned: %v", err)
	}

	// With total=3: one API borrow + one overdue loan are outstanding, so
	// exactly one copy must still be available.
	assertLedgerInvariant(t, store, bookID)

	type loanItem struct {
		ID         int64  `json:"id"`
		Status     string `json:"status"`
		ReturnedAt string `json:"returnedAt"`
	}
	list := func(status string) []loanItem {
		rr := doRequest(t, r, http.MethodGet, "/api/v1/loans?bookId="+itoa(bookID)+"&status="+status+"&pageSize=100", "", nil)
		if rr.Code != http.StatusOK {
			t.Fatalf("list status=%s: expected 200, got %d: %s", status, rr.Code, rr.Body.String())
		}
		var env struct {
			Data []loanItem `json:"data"`
		}
		if err := json.Unmarshal(rr.Body.Bytes(), &env); err != nil {
			t.Fatalf("decode list status=%s: %v", status, err)
		}
		return env.Data
	}

	activeRows := list("active")
	overdueRows := list("overdue")
	returnedRows := list("returned")

	if len(activeRows) != 1 {
		t.Errorf("expected exactly 1 active loan, got %d: %+v", len(activeRows), activeRows)
	}
	for _, row := range activeRows {
		if row.Status != "active" || row.ReturnedAt != "" {
			t.Errorf("active list contains a non-active/returned loan: %+v", row)
		}
	}
	if len(overdueRows) != 1 || overdueRows[0].ID != overdue.ID {
		t.Errorf("expected exactly the seeded overdue loan, got %+v", overdueRows)
	}
	for _, row := range overdueRows {
		if row.ReturnedAt != "" {
			t.Errorf("overdue list contains a returned loan: %+v", row)
		}
	}
	if len(returnedRows) != 1 {
		t.Errorf("expected exactly 1 returned loan, got %d: %+v", len(returnedRows), returnedRows)
	}
	for _, row := range returnedRows {
		if row.Status != "returned" || row.ReturnedAt == "" {
			t.Errorf("returned list contains a non-returned loan: %+v", row)
		}
	}

	// No loan id may appear in two mutually-exclusive lists.
	seen := map[int64]string{}
	for name, rows := range map[string][]loanItem{"active": activeRows, "overdue": overdueRows, "returned": returnedRows} {
		for _, row := range rows {
			if prev, ok := seen[row.ID]; ok {
				t.Errorf("loan %d appears in both %s and %s", row.ID, prev, name)
			}
			seen[row.ID] = name
		}
	}
	if len(seen) != 3 {
		t.Errorf("expected all 3 loans classified exactly once, got %d", len(seen))
	}
}
