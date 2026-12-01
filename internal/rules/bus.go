package rules

import "sync"

// ChangeBus is a process-local fan-out signal for "rules were committed".
//
// The HTTP API process publishes after a successful create/update/delete;
// the scanner process subscribes and kicks an immediate snapshot reload.
// In the production topology the API server and scanner run in separate
// containers, so the Postgres LISTEN/NOTIFY bridge (see pg_notify.go) carries
// the same signal across processes; the in-process bus additionally covers
// co-located/test deployments.
//
// Signals are coalescing edge notifications: a subscriber channel has a small
// buffer and Publish never blocks on a slow subscriber.
type ChangeBus struct {
	mu   sync.RWMutex
	subs map[chan struct{}]struct{}
}

// NewChangeBus creates an empty bus.
func NewChangeBus() *ChangeBus {
	return &ChangeBus{subs: make(map[chan struct{}]struct{})}
}

// Subscribe registers a buffered subscriber. The returned channel receives
// one empty signal per Publish (coalesced while its buffer is full). The
// returned cancel function unregisters the subscription and is safe to call
// multiple times.
func (b *ChangeBus) Subscribe(bufferSize int) (<-chan struct{}, func()) {
	if bufferSize <= 0 {
		bufferSize = 1
	}
	ch := make(chan struct{}, bufferSize)

	b.mu.Lock()
	b.subs[ch] = struct{}{}
	b.mu.Unlock()

	cancel := func() {
		b.mu.Lock()
		defer b.mu.Unlock()
		if _, ok := b.subs[ch]; ok {
			delete(b.subs, ch)
			close(ch)
		}
	}
	return ch, cancel
}

// Publish delivers a non-blocking change signal to every subscriber.
func (b *ChangeBus) Publish() {
	b.mu.RLock()
	subs := make([]chan struct{}, 0, len(b.subs))
	for ch := range b.subs {
		subs = append(subs, ch)
	}
	b.mu.RUnlock()

	for _, ch := range subs {
		select {
		case ch <- struct{}{}:
		default: // subscriber lagging; a later reload reads the newest state anyway
		}
	}
}

// defaultBus is the process-wide bus used by HTTP handlers and the default
// scanner wiring. Tests construct their own buses via NewChangeBus.
var defaultBus = NewChangeBus()

// DefaultBus returns the process-wide change bus.
func DefaultBus() *ChangeBus { return defaultBus }

// NotifyChanged publishes a rule-change signal on the default bus.
func NotifyChanged() { defaultBus.Publish() }
