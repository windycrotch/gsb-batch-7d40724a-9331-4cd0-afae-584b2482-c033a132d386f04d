package services

import (
	"context"
	"os"
	"sync"
	"testing"

	"github.com/alpkeskin/rota/core/internal/database"
	"github.com/alpkeskin/rota/core/internal/models"
	"github.com/alpkeskin/rota/core/internal/proxy"
	"github.com/alpkeskin/rota/core/internal/repository"
	"github.com/alpkeskin/rota/core/pkg/logger"
	"github.com/jackc/pgx/v5/pgxpool"
)

// openPoolSvcTestDB opens the env-gated test DB with a minimal proxies table.
func openPoolSvcTestDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("ROTA_TEST_DSN")
	if dsn == "" {
		t.Skip("ROTA_TEST_DSN not set")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		t.Fatalf("ping: %v", err)
	}
	t.Cleanup(pool.Close)
	if _, err := pool.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS proxies (
			id SERIAL PRIMARY KEY,
			address VARCHAR(255) NOT NULL,
			protocol VARCHAR(20) NOT NULL DEFAULT 'http',
			username VARCHAR(255),
			password TEXT,
			status VARCHAR(20) NOT NULL DEFAULT 'idle',
			requests BIGINT NOT NULL DEFAULT 0,
			successful_requests BIGINT NOT NULL DEFAULT 0,
			failed_requests BIGINT NOT NULL DEFAULT 0,
			avg_response_time INTEGER DEFAULT 0,
			last_check TIMESTAMP,
			last_error TEXT,
			created_at TIMESTAMP NOT NULL DEFAULT NOW(),
			updated_at TIMESTAMP NOT NULL DEFAULT NOW()
		);
	`); err != nil {
		t.Fatalf("create proxies: %v", err)
	}
	return pool
}

// recordingHook captures every (proxyID, status) the PoolService emits and fans
// it through a real availability registry, proving end-to-end convergence with
// a pool selector.
type recordingHook struct {
	mu       sync.Mutex
	events   []statusEvent
	registry *proxy.AvailabilityRegistry
}

type statusEvent struct {
	proxyID int
	status  string
}

func (h *recordingHook) onStatusChange(proxyID int, status string) {
	h.mu.Lock()
	h.events = append(h.events, statusEvent{proxyID, status})
	h.mu.Unlock()
	switch status {
	case "active", "idle":
		h.registry.MarkAvailable(proxyID)
	case "failed":
		h.registry.MarkUnavailable(proxyID)
	}
}

func (h *recordingHook) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.events)
}

// TestPoolService_StatusChangeHookFiresOnTransition verifies:
//   - the hook fires only when the persisted status actually changes;
//   - repeated same-status writes do not re-fire (no epoch churn / re-fencing);
//   - the emitted transition converges a real pool selector via the registry.
func TestPoolService_StatusChangeHookFiresOnTransition(t *testing.T) {
	pool := openPoolSvcTestDB(t)
	ctx := context.Background()

	var id int
	if err := pool.QueryRow(ctx,
		`INSERT INTO proxies (address, protocol, status) VALUES ('10.60.0.1:8080','http','active') RETURNING id`,
	).Scan(&id); err != nil {
		t.Fatalf("insert: %v", err)
	}
	t.Cleanup(func() { pool.Exec(context.Background(), `DELETE FROM proxies WHERE id=$1`, id) }) //nolint:errcheck

	reg := proxy.NewAvailabilityRegistry()
	hook := &recordingHook{registry: reg}

	// Build a real selector holding the proxy and register it with the same
	// registry the hook fans out through.
	sel := proxy.NewPoolSelectorForTest(t, reg,
		models.ProxyPool{ID: 99, RotationMethod: "roundrobin"},
		&models.Proxy{ID: id, Address: "10.60.0.1:8080", Protocol: "http", Status: "active"},
	)

	svc := NewPoolService(
		repository.NewPoolRepository(&database.DB{Pool: pool}),
		repository.NewProxyRepository(&database.DB{Pool: pool}),
		logger.New("error"),
	)
	svc.SetStatusChangeHook(hook.onStatusChange)

	// active -> failed: must fire once and evict in-memory.
	svc.updateProxyStatus(ctx, id, "failed")
	if got := hook.count(); got != 1 {
		t.Fatalf("expected 1 transition event, got %d", got)
	}
	if avail, _ := sel.Snapshot(); contains(avail, id) {
		t.Fatal("selector should have evicted the proxy after failed transition")
	}

	// failed -> failed: same status, must NOT fire again.
	svc.updateProxyStatus(ctx, id, "failed")
	if got := hook.count(); got != 1 {
		t.Fatalf("same-status write re-fired the hook: %d events", got)
	}

	// failed -> active: fires again and re-inserts the proxy.
	svc.updateProxyStatus(ctx, id, "active")
	if got := hook.count(); got != 2 {
		t.Fatalf("expected 2 transition events, got %d", got)
	}
	if avail, _ := sel.Snapshot(); !contains(avail, id) {
		t.Fatal("selector should have recovered the proxy after active transition")
	}
}

func contains(ids []int, want int) bool {
	for _, id := range ids {
		if id == want {
			return true
		}
	}
	return false
}
