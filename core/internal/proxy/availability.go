package proxy

import "sync"

// AvailabilityObserver is implemented by components that keep an in-memory view
// of per-proxy availability (PoolSelector) and must stay consistent with the
// authoritative status transitions produced by health checks.
type AvailabilityObserver interface {
	// OnProxyAvailable is invoked after a proxy is confirmed healthy again.
	OnProxyAvailable(proxyID int)
	// OnProxyUnavailable is invoked after a proxy is confirmed unhealthy.
	OnProxyUnavailable(proxyID int)
}

// AvailabilityRegistry fans authoritative proxy availability transitions out
// to every live pool selector (including selectors owned by different cached
// user chains), so that:
//   - a health-check recovery re-enters a proxy into rotation immediately,
//     instead of waiting for the next periodic pool refresh;
//   - a health-check failure is mirrored in-memory and no selector keeps
//     dispatching traffic to a proxy that was just declared dead.
//
// The registry only relays transitions; it holds no proxy state of its own.
type AvailabilityRegistry struct {
	mu        sync.RWMutex
	observers map[AvailabilityObserver]struct{}
}

// NewAvailabilityRegistry creates an empty registry.
func NewAvailabilityRegistry() *AvailabilityRegistry {
	return &AvailabilityRegistry{observers: make(map[AvailabilityObserver]struct{})}
}

// Register adds an observer. It is safe to call concurrently with notifications.
func (r *AvailabilityRegistry) Register(o AvailabilityObserver) {
	r.mu.Lock()
	r.observers[o] = struct{}{}
	r.mu.Unlock()
}

// Unregister removes an observer (call when a selector is discarded so the
// registry cannot accumulate references to dead selectors).
func (r *AvailabilityRegistry) Unregister(o AvailabilityObserver) {
	r.mu.Lock()
	delete(r.observers, o)
	r.mu.Unlock()
}

// snapshotObservers returns a copied observer list so notification fan-out
// never holds the registry lock while calling into selector code (which takes
// its own mutex), avoiding lock-ordering hazards.
func (r *AvailabilityRegistry) snapshotObservers() []AvailabilityObserver {
	r.mu.RLock()
	list := make([]AvailabilityObserver, 0, len(r.observers))
	for o := range r.observers {
		list = append(list, o)
	}
	r.mu.RUnlock()
	return list
}

// MarkAvailable announces that proxyID recovered and may re-enter rotation.
func (r *AvailabilityRegistry) MarkAvailable(proxyID int) {
	for _, o := range r.snapshotObservers() {
		o.OnProxyAvailable(proxyID)
	}
}

// MarkUnavailable announces that proxyID failed a health check and must leave
// rotation immediately.
func (r *AvailabilityRegistry) MarkUnavailable(proxyID int) {
	for _, o := range r.snapshotObservers() {
		o.OnProxyUnavailable(proxyID)
	}
}

// DefaultAvailabilityRegistry is the process-wide registry wiring health-check
// transitions to the pool selectors created by the proxy engine. A single Rota
// process runs one proxy engine, so a package-level registry keeps the observer
// wiring out of every constructor while remaining replaceable in tests.
var DefaultAvailabilityRegistry = NewAvailabilityRegistry()
