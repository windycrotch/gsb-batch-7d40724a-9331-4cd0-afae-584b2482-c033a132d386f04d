package handler

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// The tests in this file exercise POST /fn/orders through a real HTTP server
// (httptest.NewServer + http.Client), covering idempotent replay, conflict
// rejection, stock rollback and concurrency.

// shopHTTP serves the shop project over real HTTP against a fresh database.
type shopHTTP struct {
	t   *testing.T
	api *testAPI
	srv *httptest.Server
}

func newShopHTTP(t *testing.T) *shopHTTP {
	t.Helper()
	api := newShopAPI(t)
	s := &shopHTTP{t: t, api: api, srv: httptest.NewServer(api.handler)}
	t.Cleanup(s.srv.Close)
	return s
}

// postOrder posts body to /fn/orders, with an Idempotency-Key header when key
// is non-empty.
func (s *shopHTTP) postOrder(key, body string) (int, map[string]any, string) {
	s.t.Helper()
	req, err := http.NewRequest(http.MethodPost, s.srv.URL+"/fn/orders", bytes.NewReader([]byte(body)))
	if err != nil {
		s.t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set(IdempotencyKeyHeader, key)
	}
	resp, err := s.srv.Client().Do(req)
	if err != nil {
		s.t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		s.t.Fatal(err)
	}
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	return resp.StatusCode, out, string(raw)
}

func (s *shopHTTP) orderBody(productID string, qty int) string {
	return fmt.Sprintf(`{"product_id":%q,"qty":%d}`, productID, qty)
}

func (s *shopHTTP) stockOf(productID string) int {
	s.t.Helper()
	db, err := openSQLite(s.api.dbPath)
	if err != nil {
		s.t.Fatal(err)
	}
	defer db.Close()
	var stock int
	if err := db.QueryRow(`SELECT stock FROM products WHERE id = ?`, productID).Scan(&stock); err != nil {
		s.t.Fatal(err)
	}
	return stock
}

func (s *shopHTTP) orderCount() int {
	s.t.Helper()
	return countRows(s.t, s.api.dbPath, "orders")
}

// A first order with an idempotency key succeeds and returns the new order.
func TestIdempotency_FirstOrderSucceeds(t *testing.T) {
	s := newShopHTTP(t)

	code, out, raw := s.postOrder("key-first", s.orderBody(widget, 1))
	if code != http.StatusCreated || out["order_id"] == nil || out["left"] != float64(2) {
		t.Fatalf("first order: %d %s", code, raw)
	}
	if s.orderCount() != 1 || s.stockOf(widget) != 2 {
		t.Fatalf("after first order: orders=%d stock=%d", s.orderCount(), s.stockOf(widget))
	}
}

// Repeating the same request with the same idempotency key replays the first
// response: same order, and stock is deducted only once.
func TestIdempotency_ReplayReturnsSameOrderAndDeductsOnce(t *testing.T) {
	s := newShopHTTP(t)
	body := s.orderBody(widget, 1)

	code, first, raw := s.postOrder("key-dup", body)
	if code != http.StatusCreated {
		t.Fatalf("first order: %d %s", code, raw)
	}

	for i := 0; i < 3; i++ {
		code, replay, raw := s.postOrder("key-dup", body)
		if code != http.StatusCreated {
			t.Fatalf("replay %d: %d %s", i, code, raw)
		}
		if replay["order_id"] != first["order_id"] || replay["left"] != first["left"] {
			t.Fatalf("replay %d returned a different result: first=%v replay=%v", i, first, replay)
		}
	}
	if n := s.orderCount(); n != 1 {
		t.Fatalf("replays created extra orders: %d orders", n)
	}
	if stock := s.stockOf(widget); stock != 2 {
		t.Fatalf("stock deducted more than once: %d", stock)
	}
}

// The same idempotency key with a different product or quantity is rejected
// and must not merge two different orders into one.
func TestIdempotency_SameKeyDifferentPayloadRejected(t *testing.T) {
	s := newShopHTTP(t)

	code, _, raw := s.postOrder("key-conflict", s.orderBody(widget, 1))
	if code != http.StatusCreated {
		t.Fatalf("first order: %d %s", code, raw)
	}

	for _, body := range []string{s.orderBody(widget, 2), s.orderBody(gadget, 1)} {
		code, _, raw := s.postOrder("key-conflict", body)
		if code != http.StatusConflict {
			t.Fatalf("%s: want 409, got %d %s", body, code, raw)
		}
	}
	if n := s.orderCount(); n != 1 {
		t.Fatalf("conflicting requests created orders: %d orders", n)
	}
	if s.stockOf(widget) != 2 || s.stockOf(gadget) != 10 {
		t.Fatalf("conflicting requests touched stock: widget=%d gadget=%d", s.stockOf(widget), s.stockOf(gadget))
	}
}

// A request without an idempotency key is plain order processing, even if it
// repeats an earlier keyed request's payload.
func TestIdempotency_NoKeyProcessesNormally(t *testing.T) {
	s := newShopHTTP(t)
	body := s.orderBody(widget, 1)

	if code, _, raw := s.postOrder("key-plain", body); code != http.StatusCreated {
		t.Fatalf("keyed order: %d %s", code, raw)
	}
	code, keyed, _ := s.postOrder("key-plain", body)
	code2, plain, raw2 := s.postOrder("", body)
	if code != http.StatusCreated || code2 != http.StatusCreated {
		t.Fatalf("keyed=%d plain=%d %s", code, code2, raw2)
	}
	if plain["order_id"] == keyed["order_id"] {
		t.Fatalf("unkeyed request reused the keyed order: %v", plain)
	}
	if n := s.orderCount(); n != 2 {
		t.Fatalf("want 2 orders, got %d", n)
	}
	if stock := s.stockOf(widget); stock != 1 {
		t.Fatalf("want stock 1, got %d", stock)
	}
}

// Ordering more than the stock rolls back: no order row, stock untouched, and
// the client gets a clear 409.
func TestOrder_InsufficientStockRollsBackCleanly(t *testing.T) {
	s := newShopHTTP(t)

	code, out, raw := s.postOrder("key-oos", s.orderBody(widget, 99))
	if code != http.StatusConflict || out["error"] != "out of stock" || out["available"] != float64(3) {
		t.Fatalf("out of stock: %d %s", code, raw)
	}
	if n := s.orderCount(); n != 0 {
		t.Fatalf("rolled-back order persisted: %d orders", n)
	}
	if stock := s.stockOf(widget); stock != 3 {
		t.Fatalf("stock changed by failed order: %d", stock)
	}
}

// Concurrent orders for a product whose stock covers only one of them:
// exactly one succeeds, the rest get out-of-stock, and stock never goes
// negative or gets stuck at an intermediate value.
func TestOrder_ConcurrentSameProductOnlyOneWins(t *testing.T) {
	s := newShopHTTP(t)
	execSQL(s.t, s.api.dbPath, `UPDATE products SET stock = 1 WHERE id = ?`, gizmo)

	const racers = 8
	codes := make([]int, racers)
	bodies := make([]string, racers)
	var wg sync.WaitGroup
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			code, _, raw := s.postOrder("", s.orderBody(gizmo, 1))
			codes[i], bodies[i] = code, raw
		}(i)
	}
	wg.Wait()

	created, conflicts := 0, 0
	for i, code := range codes {
		switch code {
		case http.StatusCreated:
			created++
		case http.StatusConflict:
			conflicts++
		default:
			t.Fatalf("racer %d: unexpected status %d %s", i, code, bodies[i])
		}
	}
	if created != 1 || conflicts != racers-1 {
		t.Fatalf("want 1 success and %d conflicts, got %d/%d: %v", racers-1, created, conflicts, codes)
	}
	if n := s.orderCount(); n != 1 {
		t.Fatalf("want exactly 1 order, got %d", n)
	}
	if stock := s.stockOf(gizmo); stock != 0 {
		t.Fatalf("want stock 0, got %d", stock)
	}
}

// Concurrent requests carrying the same idempotency key execute the order
// exactly once: every response shows the same order and stock drops once.
func TestIdempotency_ConcurrentSameKeyDeductsOnce(t *testing.T) {
	s := newShopHTTP(t)
	body := s.orderBody(widget, 1)

	const racers = 8
	codes := make([]int, racers)
	orderIDs := make([]any, racers)
	var wg sync.WaitGroup
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			code, out, _ := s.postOrder("key-race", body)
			codes[i], orderIDs[i] = code, out["order_id"]
		}(i)
	}
	wg.Wait()

	for i, code := range codes {
		if code != http.StatusCreated {
			t.Fatalf("racer %d: want 201, got %d", i, code)
		}
		if orderIDs[i] != orderIDs[0] {
			t.Fatalf("racer %d saw a different order: %v vs %v", i, orderIDs[i], orderIDs[0])
		}
	}
	if n := s.orderCount(); n != 1 {
		t.Fatalf("concurrent duplicates created %d orders", n)
	}
	if stock := s.stockOf(widget); stock != 2 {
		t.Fatalf("stock deducted more than once: %d", stock)
	}
}

// After a failed (rolled-back) order the database is in a clean state and
// later orders — with or without a key — still succeed.
func TestOrder_OrderingStillWorksAfterFailure(t *testing.T) {
	s := newShopHTTP(t)

	if code, _, raw := s.postOrder("key-retry", s.orderBody(widget, 99)); code != http.StatusConflict {
		t.Fatalf("out of stock: %d %s", code, raw)
	}
	// The failed attempt did not burn its idempotency key: retrying a valid
	// order with the same key executes and succeeds.
	code, out, raw := s.postOrder("key-retry", s.orderBody(widget, 1))
	if code != http.StatusCreated || out["order_id"] == nil {
		t.Fatalf("retry after failure: %d %s", code, raw)
	}
	if code, _, raw := s.postOrder("", s.orderBody(widget, 1)); code != http.StatusCreated {
		t.Fatalf("unkeyed order after failure: %d %s", code, raw)
	}
	if n := s.orderCount(); n != 2 {
		t.Fatalf("want 2 orders, got %d", n)
	}
	if stock := s.stockOf(widget); stock != 1 {
		t.Fatalf("want stock 1, got %d", stock)
	}
}
