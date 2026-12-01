package proxy

import (
	"context"
	"fmt"
	"math/rand/v2"
	"sync"

	"github.com/alpkeskin/rota/core/internal/database"
	"github.com/alpkeskin/rota/core/internal/models"
)

// PoolSelector selects a proxy from a specific pool using the pool's rotation
// strategy. It keeps in-memory state (round-robin / stick cursors, eviction
// state) per pool instance.
//
// Concurrency model: every field is guarded by mu. Select/Refresh and the
// availability callbacks all take mu, so a request selection always observes a
// single, internally consistent membership snapshot — it can never index into
// a slice that Refresh is mid-way through replacing.
type PoolSelector struct {
	db       *database.DB
	poolID   int
	method   string // roundrobin | random | stick
	stick    int    // stick_count
	registry *AvailabilityRegistry

	mu sync.Mutex
	// members is the full pool membership snapshot from the last Refresh,
	// ordered by proxy id. It is only replaced wholesale under mu, never
	// mutated in place.
	members []*models.Proxy
	// available is members minus the proxies currently evicted (request-path
	// failures or health-check failures). Recomputed whenever membership or the
	// unavailable set changes. It is the only slice Select indexes into.
	available []*models.Proxy
	// unavailable holds proxy ids evicted from rotation while still belonging
	// to the pool. A proxy leaves this set on health-check recovery or when a
	// Refresh sees it is no longer a pool member / is not failed in the DB.
	unavailable map[int]struct{}

	// Cursors track proxy IDs rather than slice positions. Membership refreshes
	// therefore can never push a numeric index out of bounds or make it point
	// at a different proxy; the cursor is simply re-resolved (or skipped)
	// against the new snapshot.
	rrProxyID    int
	stickProxyID int
	stickServed  int

	// epochs is a per-proxy generation counter. Any availability transition
	// (evict or recover) bumps it; attempts that observed an older epoch are
	// fenced off, so a failure report arriving late — after the proxy already
	// recovered — cannot evict it a second time.
	epochs map[int]uint64
}

// NewPoolSelector creates a PoolSelector for the given pool and registers it
// with the process-wide availability registry so health-check transitions reach
// it immediately.
func NewPoolSelector(db *database.DB, pool models.ProxyPool) *PoolSelector {
	ps := &PoolSelector{
		db:          db,
		poolID:      pool.ID,
		method:      pool.RotationMethod,
		stick:       pool.StickCount,
		registry:    DefaultAvailabilityRegistry,
		unavailable: make(map[int]struct{}),
		epochs:      make(map[int]uint64),
	}
	ps.registry.Register(ps)
	return ps
}

// Close unregisters the selector from the availability registry. Call it when
// the owning chain is discarded (user-chain cache eviction, shutdown) so the
// registry does not retain stale selectors.
func (ps *PoolSelector) Close() {
	if ps.registry != nil {
		ps.registry.Unregister(ps)
	}
}

// NewPoolSelectorForTest builds a selector backed by an explicit registry and
// pre-loaded members, without touching the database. It is intended for tests
// in other packages that need to observe registry-driven availability
// convergence. The returned selector is registered with reg and must be closed
// via t.Cleanup(sel.Close).
func NewPoolSelectorForTest(tb testTB, reg *AvailabilityRegistry, pool models.ProxyPool, proxies ...*models.Proxy) *PoolSelector {
	tb.Helper()
	ps := &PoolSelector{
		poolID:      pool.ID,
		method:      pool.RotationMethod,
		stick:       pool.StickCount,
		registry:    reg,
		unavailable: make(map[int]struct{}),
		epochs:      make(map[int]uint64),
		members:     proxies,
	}
	ps.reconcileLocked()
	reg.Register(ps)
	tb.Cleanup(ps.Close)
	return ps
}

// testTB is the subset of *testing.T used by test constructors, so the proxy
// package does not need to import testing in non-test production code.
type testTB interface {
	Helper()
	Cleanup(func())
}

// loadPoolProxies runs the membership query outside the lock; only the result
// is swapped in under mu, keeping the critical section small.
func (ps *PoolSelector) loadPoolProxies(ctx context.Context) ([]*models.Proxy, error) {
	rows, err := ps.db.Pool.Query(ctx, `
		SELECT p.id, p.address, p.protocol, p.username, p.password,
		       p.status, p.requests, p.successful_requests, p.failed_requests,
		       p.avg_response_time, p.last_check, p.last_error, p.created_at, p.updated_at
		FROM proxies p
		JOIN pool_proxies pp ON pp.proxy_id = p.id
		WHERE pp.pool_id = $1
		  AND p.status IN ('active', 'idle')
		ORDER BY p.id
	`, ps.poolID)
	if err != nil {
		return nil, fmt.Errorf("pool selector refresh: %w", err)
	}
	defer rows.Close()

	var proxies []*models.Proxy
	for rows.Next() {
		var p models.Proxy
		if err := rows.Scan(
			&p.ID, &p.Address, &p.Protocol, &p.Username, &p.Password,
			&p.Status, &p.Requests, &p.SuccessfulRequests, &p.FailedRequests,
			&p.AvgResponseTime, &p.LastCheck, &p.LastError, &p.CreatedAt, &p.UpdatedAt,
		); err != nil {
			return nil, fmt.Errorf("pool selector scan: %w", err)
		}
		proxies = append(proxies, &p)
	}
	return proxies, rows.Err()
}

// Refresh atomically swaps in a fresh membership snapshot and reconciles the
// eviction state with the database: proxies that left the pool are forgotten,
// and proxies whose DB status flipped back to active/idle re-enter rotation.
// Cursors are re-resolved against the new snapshot by proxy id, so they can
// never point out of bounds or at the wrong proxy.
func (ps *PoolSelector) Refresh(ctx context.Context) error {
	proxies, err := ps.loadPoolProxies(ctx)
	if err != nil {
		return err
	}

	ps.mu.Lock()
	defer ps.mu.Unlock()

	ps.members = proxies
	ps.reconcileLocked()
	return nil
}

// reconcileLocked rebuilds the available list and all derived state from
// members + unavailable. Callers must hold mu.
func (ps *PoolSelector) reconcileLocked() {
	memberIDs := make(map[int]struct{}, len(ps.members))
	available := make([]*models.Proxy, 0, len(ps.members))
	for _, p := range ps.members {
		memberIDs[p.ID] = struct{}{}
		if _, evicted := ps.unavailable[p.ID]; !evicted {
			available = append(available, p)
		}
	}

	// Drop bookkeeping for proxies that are no longer pool members; keeping it
	// would leak map entries and could resurrect a stale cursor.
	for id := range ps.unavailable {
		if _, ok := memberIDs[id]; !ok {
			delete(ps.unavailable, id)
			delete(ps.epochs, id)
		}
	}
	ps.available = available

	if len(available) == 0 {
		ps.rrProxyID = 0
		ps.stickProxyID = 0
		ps.stickServed = 0
		return
	}

	// Re-resolve the round-robin cursor. If its proxy disappeared (left the
	// pool or currently evicted), pin it to the first available proxy without
	// advancing past it, so no healthy proxy is skipped.
	if !ps.isAvailableLocked(ps.rrProxyID) {
		ps.rrProxyID = available[0].ID
	}
	if !ps.isAvailableLocked(ps.stickProxyID) {
		ps.stickProxyID = available[0].ID
		ps.stickServed = 0
	}
}

// isAvailableLocked reports whether proxyID is currently selectable.
// Callers must hold mu.
func (ps *PoolSelector) isAvailableLocked(proxyID int) bool {
	if proxyID == 0 {
		return false
	}
	if _, evicted := ps.unavailable[proxyID]; evicted {
		return false
	}
	for _, p := range ps.available {
		if p.ID == proxyID {
			return true
		}
	}
	return false
}

// HasActive returns true if the pool currently has at least one selectable
// (active/idle, non-evicted) proxy.
func (ps *PoolSelector) HasActive() bool {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return len(ps.available) > 0
}

// Select picks the next proxy according to the pool's rotation method. The
// returned proxy always comes from the same consistent snapshot observed under
// the lock, so it can never be an already-removed member.
func (ps *PoolSelector) Select(ctx context.Context) (*models.Proxy, error) {
	p, _, err := ps.SelectWithEpoch(ctx)
	return p, err
}

// SelectWithEpoch behaves like Select but also returns the proxy's current
// availability epoch. Callers performing a network attempt keep the epoch and
// pass it back when reporting failure (PoolChain.markFailed), fencing off
// stale failure reports for proxies that recovered in the meantime.
func (ps *PoolSelector) SelectWithEpoch(_ context.Context) (*models.Proxy, uint64, error) {
	ps.mu.Lock()
	defer ps.mu.Unlock()

	if len(ps.available) == 0 {
		return nil, 0, fmt.Errorf("pool %d has no active proxies", ps.poolID)
	}

	switch ps.method {
	case "random":
		// math/rand/v2: per-goroutine, lock-free; crypto randomness isn't needed
		// for pool load balancing.
		p := ps.available[rand.IntN(len(ps.available))]
		return p, ps.epochs[p.ID], nil

	case "stick":
		p := ps.availableProxyLocked(ps.stickProxyID)
		if p == nil {
			// Defensive: reconcile keeps stickProxyID valid, but never index a
			// nil/stale cursor.
			p = ps.available[0]
			ps.stickProxyID = p.ID
			ps.stickServed = 0
		}
		ps.stickServed++
		if ps.stick <= 0 {
			ps.stick = 10
		}
		if ps.stickServed >= ps.stick {
			// Advance to the next available proxy round-robin style by id order.
			next := ps.nextAvailableLocked(ps.stickProxyID)
			ps.stickProxyID = next.ID
			ps.stickServed = 0
		}
		return p, ps.epochs[p.ID], nil

	default: // roundrobin
		p := ps.availableProxyLocked(ps.rrProxyID)
		if p == nil {
			p = ps.available[0]
			ps.rrProxyID = p.ID
		}
		// Advance the cursor to the next available proxy; modulo semantics are
		// expressed over the current available list so the cursor wraps without
		// ever landing out of bounds.
		ps.rrProxyID = ps.nextAvailableLocked(p.ID).ID
		return p, ps.epochs[p.ID], nil
	}
}

// availableProxyLocked resolves a cursor id to its proxy in the current
// available snapshot, or nil if it is not selectable. Callers must hold mu.
func (ps *PoolSelector) availableProxyLocked(id int) *models.Proxy {
	for _, p := range ps.available {
		if p.ID == id {
			return p
		}
	}
	return nil
}

// nextAvailableLocked returns the available proxy following the proxy with the
// given id, wrapping to the first one (round-robin). Callers must hold mu and
// the available list is guaranteed non-empty.
func (ps *PoolSelector) nextAvailableLocked(id int) *models.Proxy {
	for i, p := range ps.available {
		if p.ID == id {
			return ps.available[(i+1)%len(ps.available)]
		}
	}
	return ps.available[0]
}

// MarkUnavailable evicts a proxy from rotation. It is called from the request
// retry path (after the failure threshold) and from the availability registry
// (health-check failure). The epoch is bumped on every transition so any
// in-flight attempt on the proxy is fenced when it reports back.
func (ps *PoolSelector) MarkUnavailable(proxyID int) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	ps.markUnavailableLocked(proxyID)
}

// markUnavailableLocked performs the eviction assuming the caller already
// holds mu. It lets the chain validate the epoch and evict atomically under a
// single lock acquisition, closing the check-then-act race with a concurrent
// health-check recovery.
func (ps *PoolSelector) markUnavailableLocked(proxyID int) {
	if _, member := ps.findMemberLocked(proxyID); !member {
		return // not in this pool, nothing to do
	}
	if _, already := ps.unavailable[proxyID]; already {
		// Re-asserting an existing eviction still invalidates in-flight attempts
		// that started before a prior eviction.
		ps.epochs[proxyID]++
		return
	}
	ps.unavailable[proxyID] = struct{}{}
	ps.epochs[proxyID]++
	ps.reconcileLocked()
}

// MarkAvailable returns a previously evicted proxy to rotation after a
// successful health check. The epoch is always bumped on a recovery verdict —
// even if the proxy was not locally evicted (e.g. a Refresh already restored
// it from the DB) — so failure reports from attempts that ran against the old
// incarnation remain fenced and cannot re-evict a now-healthy proxy.
func (ps *PoolSelector) MarkAvailable(proxyID int) {
	ps.mu.Lock()
	defer ps.mu.Unlock()

	if _, member := ps.findMemberLocked(proxyID); !member {
		return // unknown to this pool
	}
	delete(ps.unavailable, proxyID)
	ps.epochs[proxyID]++
	ps.reconcileLocked()
}

// OnProxyAvailable implements AvailabilityObserver.
func (ps *PoolSelector) OnProxyAvailable(proxyID int) { ps.MarkAvailable(proxyID) }

// OnProxyUnavailable implements AvailabilityObserver.
func (ps *PoolSelector) OnProxyUnavailable(proxyID int) { ps.MarkUnavailable(proxyID) }

// findMemberLocked returns the member proxy with the given id.
// Callers must hold mu.
func (ps *PoolSelector) findMemberLocked(proxyID int) (*models.Proxy, bool) {
	for _, p := range ps.members {
		if p.ID == proxyID {
			return p, true
		}
	}
	return nil, false
}

// RemoveProxy evicts a specific proxy from the in-memory available list.
// Retained as the explicit request-path eviction entry point; it delegates to
// the snapshot-safe MarkUnavailable rather than mutating a slice in place
// (the old in-place filter aliased the backing array and could corrupt a
// concurrent Refresh).
func (ps *PoolSelector) RemoveProxy(proxyID int) {
	ps.MarkUnavailable(proxyID)
}

// Snapshot returns copies of the currently selectable proxy ids and the full
// member ids. It is intended for tests and diagnostics.
func (ps *PoolSelector) Snapshot() (availableIDs, memberIDs []int) {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	for _, p := range ps.available {
		availableIDs = append(availableIDs, p.ID)
	}
	for _, p := range ps.members {
		memberIDs = append(memberIDs, p.ID)
	}
	return availableIDs, memberIDs
}
