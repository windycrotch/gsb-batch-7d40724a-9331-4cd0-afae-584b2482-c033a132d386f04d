package proxy

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/pkg/logger"
)

// ensureProxyRequestsTable creates the proxy_requests table (migration 6 DDL,
// without the Timescale hypertable) so handler-driven RequestRecords persist.
func ensureProxyRequestsTable(t *testing.T, db *testDB) {
	t.Helper()
	if _, err := db.Pool.Exec(context.Background(), `
		CREATE TABLE IF NOT EXISTS proxy_requests (
			id BIGSERIAL PRIMARY KEY,
			timestamp TIMESTAMP NOT NULL DEFAULT NOW(),
			proxy_id INTEGER REFERENCES proxies(id) ON DELETE CASCADE,
			proxy_address VARCHAR(255) NOT NULL,
			method VARCHAR(10) NOT NULL,
			url TEXT,
			status_code INTEGER,
			response_time INTEGER,
			success BOOLEAN NOT NULL,
			error TEXT
		);
	`); err != nil {
		t.Fatalf("create proxy_requests: %v", err)
	}
}

// seedProxyRow inserts a proxies row with a fixed id so request records satisfy
// the proxy_requests foreign key. The row is removed on test cleanup.
func seedProxyRow(t *testing.T, db *testDB, id int, address string) {
	t.Helper()
	if _, err := db.Pool.Exec(context.Background(),
		`INSERT INTO proxies (id, address, protocol, status) VALUES ($1, $2, 'http', 'active')
		 ON CONFLICT (id) DO NOTHING`, id, address,
	); err != nil {
		t.Fatalf("seed proxy row %d: %v", id, err)
	}
	t.Cleanup(func() {
		db.Pool.Exec(context.Background(), `DELETE FROM proxy_requests WHERE proxy_id=$1`, id) //nolint:errcheck
		db.Pool.Exec(context.Background(), `DELETE FROM proxies WHERE id=$1`, id)              //nolint:errcheck
	})
}

// TestHandler_PoolChainClientNeverHitsEvictedProxy drives the real
// UpstreamProxyHandler.HandleHTTPRequest with a PoolChain attached to the
// request context (exactly as UserAuthMiddleware does in production). After the
// bad proxy crosses the failure threshold, subsequent client requests must all
// succeed through the good proxy and never be routed to the evicted one. It
// also asserts the request records are attributed to real proxy ids.
func TestHandler_PoolChainClientNeverHitsEvictedProxy(t *testing.T) {
	db := openPoolTestDB(t)
	ensureProxyRequestsTable(t, db)

	reg := NewAvailabilityRegistry()

	badAddr, badAccepts := newResetProxy(t)
	goodAddr, goodRequests := newForwardProxy(t)

	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte("ok")) //nolint:errcheck
	}))
	t.Cleanup(target.Close)

	bad := &models.Proxy{ID: 9001, Address: badAddr, Protocol: "http", Status: "active"}
	good := &models.Proxy{ID: 9002, Address: goodAddr, Protocol: "http", Status: "active"}
	seedProxyRow(t, db, bad.ID, badAddr)
	seedProxyRow(t, db, good.ID, goodAddr)
	sel := newSelectorWithRegistry(t, reg, 1, bad, good)
	chain := newTestChain(t, 5, sel)

	handler := &UpstreamProxyHandler{
		settings: &models.RotationSettings{Timeout: 5, FollowRedirect: true},
		tracker:  db.Tracker,
		logger:   logger.New("error"),
	}

	ctx := context.WithValue(context.Background(), UserChainContextKey, chain)

	// First three client requests each tolerate one bad-proxy failure and
	// succeed via the good proxy; the third failure evicts the bad one.
	for i := 0; i < 3; i++ {
		req := httptest.NewRequest(http.MethodGet, target.URL, nil).WithContext(ctx)
		rec := httptest.NewRecorder()
		handler.HandleHTTPRequest(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("client request %d: status %d, want 200", i, rec.Code)
		}
	}

	acceptsAtEviction := badAccepts()
	if acceptsAtEviction != chainFailureThreshold {
		t.Fatalf("bad proxy accepted %d conns, want %d", acceptsAtEviction, chainFailureThreshold)
	}

	// Subsequent client requests must keep succeeding and never touch the bad
	// proxy again.
	for i := 0; i < 8; i++ {
		req := httptest.NewRequest(http.MethodGet, target.URL, nil).WithContext(ctx)
		rec := httptest.NewRecorder()
		handler.HandleHTTPRequest(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("post-eviction client request %d: status %d, want 200", i, rec.Code)
		}
	}
	if got := badAccepts(); got != acceptsAtEviction {
		t.Fatalf("evicted proxy was hit again by a client: %d -> %d", acceptsAtEviction, got)
	}
	if goodRequests() < 11 {
		t.Fatalf("good proxy served %d requests, want >= 11", goodRequests())
	}

	// All successful request records (11 total) must be attributed to the good
	// proxy. recordAsync writes from a goroutine, so poll for the final count.
	var goodRecs, badRecs int
	recordsSettled := pollFor(3*time.Second, func() bool {
		if err := db.Pool.QueryRow(context.Background(),
			`SELECT count(*) FROM proxy_requests WHERE proxy_id = $1 AND success = true`, good.ID,
		).Scan(&goodRecs); err != nil {
			return false
		}
		return goodRecs >= 11
	})
	if !recordsSettled {
		t.Fatalf("expected >= 11 success records on good proxy, got %d", goodRecs)
	}
	if err := db.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM proxy_requests WHERE proxy_id = $1`, bad.ID,
	).Scan(&badRecs); err != nil {
		t.Fatalf("count bad proxy records: %v", err)
	}
	if badRecs != 0 {
		t.Fatalf("evicted/failed bad proxy accumulated %d attributed records, want 0", badRecs)
	}
}

// TestHandler_PoolChainExhaustedAttributesFailureRecord verifies the target-3
// attribution requirement through the handler: when every proxy fails, the
// resulting record is attributed to the last proxy actually attempted.
func TestHandler_PoolChainExhaustedAttributesFailureRecord(t *testing.T) {
	db := openPoolTestDB(t)
	ensureProxyRequestsTable(t, db)

	reg := NewAvailabilityRegistry()
	// Two dead proxies (closed ports), one pool, two retries.
	dead := []*models.Proxy{
		{ID: 9030, Address: "127.0.0.1:1", Protocol: "http"},
		{ID: 9031, Address: "127.0.0.1:1", Protocol: "http"},
	}
	seedProxyRow(t, db, dead[0].ID, dead[0].Address)
	seedProxyRow(t, db, dead[1].ID, dead[1].Address)
	sel := newSelectorWithRegistry(t, reg, 1, dead...)
	chain := newTestChain(t, 2, sel)

	handler := &UpstreamProxyHandler{
		settings: &models.RotationSettings{Timeout: 5},
		tracker:  db.Tracker,
		logger:   logger.New("error"),
	}
	ctx := context.WithValue(context.Background(), UserChainContextKey, chain)

	req := httptest.NewRequest(http.MethodGet, "http://example.invalid/", nil).WithContext(ctx)
	rec := httptest.NewRecorder()
	handler.HandleHTTPRequest(rec, req)
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status = %d, want 502", rec.Code)
	}

	// The async failure record must land against one of the real attempted ids
	// (never 0), marked unsuccessful.
	var attributedID int
	var success bool
	ok := pollFor(3*time.Second, func() bool {
		err := db.Pool.QueryRow(context.Background(),
			`SELECT proxy_id, success FROM proxy_requests
			 WHERE proxy_id IN (9030, 9031) ORDER BY timestamp DESC LIMIT 1`,
		).Scan(&attributedID, &success)
		return err == nil
	})
	if !ok {
		t.Fatal("no failure record attributed to an attempted proxy")
	}
	if attributedID != 9030 && attributedID != 9031 {
		t.Fatalf("failure attributed to proxy %d, want 9030 or 9031", attributedID)
	}
	if success {
		t.Fatal("exhausted-retry record must be marked unsuccessful")
	}
}

// pollFor repeatedly evaluates fn until it returns true or the deadline elapses.
func pollFor(timeout time.Duration, fn func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if fn() {
			return true
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fn()
}
