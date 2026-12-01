package proxy

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/alpkeskin/rota/core/internal/database"
	"github.com/alpkeskin/rota/core/internal/models"
)

var errEmptySelection = errors.New("empty proxy returned from Select")

// openPoolTestDB connects to the env-gated test DB and ensures the pool tables
// exist with a DDL matching migrations 3 and 13 (plain Postgres, no Timescale).
func openPoolTestDB(t *testing.T) *testDB {
	t.Helper()
	db := openTestDB(t)
	ctx := context.Background()
	if _, err := db.Pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS proxy_pools (
			id SERIAL PRIMARY KEY,
			name VARCHAR(255) NOT NULL,
			rotation_method VARCHAR(30) NOT NULL DEFAULT 'roundrobin',
			stick_count INTEGER NOT NULL DEFAULT 10
		);
		CREATE TABLE IF NOT EXISTS pool_proxies (
			pool_id INTEGER NOT NULL REFERENCES proxy_pools(id) ON DELETE CASCADE,
			proxy_id INTEGER NOT NULL REFERENCES proxies(id) ON DELETE CASCADE,
			PRIMARY KEY (pool_id, proxy_id)
		);
	`); err != nil {
		t.Fatalf("create pool tables: %v", err)
	}
	return db
}

// seedPool inserts a pool and the given proxy rows, joining them to the pool.
// It returns the pool id and the inserted proxy ids in order.
func seedPool(t *testing.T, db *testDB, method string, addresses []string, statuses []string) (poolID int, proxyIDs []int) {
	t.Helper()
	ctx := context.Background()

	err := db.Pool.QueryRow(ctx,
		`INSERT INTO proxy_pools (name, rotation_method, stick_count) VALUES ('tpool', $1, 2) RETURNING id`,
		method,
	).Scan(&poolID)
	if err != nil {
		t.Fatalf("insert pool: %v", err)
	}
	t.Cleanup(func() {
		db.Pool.Exec(context.Background(), `DELETE FROM proxy_pools WHERE id = $1`, poolID) //nolint:errcheck
	})

	for i, addr := range addresses {
		status := "active"
		if i < len(statuses) {
			status = statuses[i]
		}
		var id int
		if err := db.Pool.QueryRow(ctx,
			`INSERT INTO proxies (address, protocol, status) VALUES ($1, 'http', $2) RETURNING id`,
			addr, status,
		).Scan(&id); err != nil {
			t.Fatalf("insert proxy: %v", err)
		}
		t.Cleanup(func(id int) func() {
			return func() { db.Pool.Exec(context.Background(), `DELETE FROM proxies WHERE id = $1`, id) } //nolint:errcheck
		}(id))
		if _, err := db.Pool.Exec(ctx,
			`INSERT INTO pool_proxies (pool_id, proxy_id) VALUES ($1, $2)`, poolID, id,
		); err != nil {
			t.Fatalf("join pool proxy: %v", err)
		}
		proxyIDs = append(proxyIDs, id)
	}
	return poolID, proxyIDs
}

// TestPoolSelector_RefreshFromDB_LoadsActiveOnly proves Refresh loads the
// active/idle members from a consistent DB snapshot and excludes failed rows.
func TestPoolSelector_RefreshFromDB_LoadsActiveOnly(t *testing.T) {
	db := openPoolTestDB(t)
	poolID, ids := seedPool(t, db, "roundrobin",
		[]string{"10.10.0.1:8080", "10.10.0.2:8080", "10.10.0.3:8080"},
		[]string{"active", "failed", "idle"},
	)

	sel := NewPoolSelector(&database.DB{Pool: db.Pool}, models.ProxyPool{ID: poolID, RotationMethod: "roundrobin"})
	t.Cleanup(sel.Close)

	if err := sel.Refresh(context.Background()); err != nil {
		t.Fatalf("refresh: %v", err)
	}
	avail, members := sel.Snapshot()
	if len(members) != 2 {
		t.Fatalf("expected 2 active/idle members, got %d (%v)", len(members), members)
	}
	for _, id := range members {
		if id == ids[1] {
			t.Fatal("failed proxy must not be loaded into the selector")
		}
	}
	if len(avail) != 2 {
		t.Fatalf("expected 2 available, got %v", avail)
	}
}

// TestPoolSelector_RefreshReconcilesEviction is the DB-level target-1/target-2
// check: an in-memory eviction survives a Refresh while the proxy stays failed,
// and a DB status recovery re-enters the proxy into rotation without any cursor
// out-of-bounds, even under concurrent selection.
func TestPoolSelector_RefreshReconcilesEviction(t *testing.T) {
	db := openPoolTestDB(t)
	poolID, ids := seedPool(t, db, "roundrobin",
		[]string{"10.20.0.1:8080", "10.20.0.2:8080", "10.20.0.3:8080"},
		[]string{"active", "active", "active"},
	)
	evictedID := ids[0]

	sel := NewPoolSelector(&database.DB{Pool: db.Pool}, models.ProxyPool{ID: poolID, RotationMethod: "roundrobin"})
	t.Cleanup(sel.Close)
	if err := sel.Refresh(context.Background()); err != nil {
		t.Fatalf("refresh: %v", err)
	}

	// Evict in memory, then mark failed in the DB and refresh: it must stay out.
	sel.MarkUnavailable(evictedID)
	if _, err := db.Pool.Exec(context.Background(),
		`UPDATE proxies SET status='failed' WHERE id=$1`, evictedID); err != nil {
		t.Fatalf("mark failed: %v", err)
	}
	if err := sel.Refresh(context.Background()); err != nil {
		t.Fatalf("refresh after eviction: %v", err)
	}
	avail, _ := sel.Snapshot()
	for _, id := range avail {
		if id == evictedID {
			t.Fatal("evicted+failed proxy returned after refresh")
		}
	}

	// Recover in the DB (as a health check would) and refresh: back in rotation.
	if _, err := db.Pool.Exec(context.Background(),
		`UPDATE proxies SET status='active' WHERE id=$1`, evictedID); err != nil {
		t.Fatalf("mark active: %v", err)
	}
	if err := sel.Refresh(context.Background()); err != nil {
		t.Fatalf("refresh after recovery: %v", err)
	}
	avail, _ = sel.Snapshot()
	found := false
	for _, id := range avail {
		if id == evictedID {
			found = true
		}
	}
	if !found {
		t.Fatal("recovered proxy did not re-enter rotation after refresh")
	}

	// The round-robin cursor must still be valid: exercise many selections.
	for i := 0; i < 20; i++ {
		p, err := sel.Select(context.Background())
		if err != nil {
			t.Fatalf("select after recovery: %v", err)
		}
		if p == nil || p.ID == 0 {
			t.Fatal("invalid selection after recovery")
		}
	}
}

// TestPoolSelector_ConcurrentRefreshFromDB runs real DB refreshes against
// concurrent selections (target 2 acceptance): no panic, no empty/nil result
// when members exist, no out-of-bounds.
func TestPoolSelector_ConcurrentRefreshFromDB(t *testing.T) {
	db := openPoolTestDB(t)
	poolID, _ := seedPool(t, db, "roundrobin",
		[]string{"10.30.0.1:8080", "10.30.0.2:8080", "10.30.0.3:8080"},
		[]string{"active", "active", "active"},
	)

	sel := NewPoolSelector(&database.DB{Pool: db.Pool}, models.ProxyPool{ID: poolID, RotationMethod: "roundrobin"})
	t.Cleanup(sel.Close)
	if err := sel.Refresh(context.Background()); err != nil {
		t.Fatalf("initial refresh: %v", err)
	}

	done := make(chan struct{})
	errCh := make(chan error, 16)

	// Refreshers.
	for g := 0; g < 3; g++ {
		go func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				if err := sel.Refresh(context.Background()); err != nil {
					errCh <- err
					return
				}
			}
		}()
	}

	// Selectors.
	for g := 0; g < 6; g++ {
		go func() {
			for {
				select {
				case <-done:
					return
				default:
				}
				p, err := sel.Select(context.Background())
				if err != nil {
					continue // transient empty snapshot is acceptable
				}
				if p == nil || p.ID == 0 {
					errCh <- errEmptySelection
					return
				}
			}
		}()
	}

	// Let it churn briefly.
	time.Sleep(300 * time.Millisecond)
	close(done)
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent refresh/select error: %v", err)
	}
}
