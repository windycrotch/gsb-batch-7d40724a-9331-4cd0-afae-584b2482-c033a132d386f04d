package rules

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// Loader builds a complete rule snapshot from the authoritative source
// (typically the database). Implementations must return an error when the
// rules cannot be loaded as a whole; the Store then keeps the last good
// snapshot.
type Loader func(ctx context.Context) (*Snapshot, error)

// ReloadErrorHandler receives every failed reload. Production wiring logs it;
// tests use it to assert failures were recorded.
type ReloadErrorHandler func(err error)

// Store holds the currently committed rule snapshot and publishes new
// snapshots atomically.
//
// Readers call Current() once per decision and then use the returned
// *Snapshot, which is immutable — this is what guarantees a single decision
// never sees rules from two generations.
//
// Reloads are serialized so that overlapping reload attempts publish in
// call order; a failed reload never replaces the current snapshot and never
// leaves the store empty (provided an initial snapshot was published).
type Store struct {
	current    atomic.Pointer[Snapshot]
	reloadMu   sync.Mutex
	loader     Loader
	onError    ReloadErrorHandler
	generation atomic.Uint64
}

// NewStore creates a Store backed by loader. initial may be nil when the
// caller intends to call Reload before serving decisions (the scanner main
// does an initial blocking reload and fails fast on error).
func NewStore(loader Loader, initial *Snapshot, onError ReloadErrorHandler) *Store {
	s := &Store{
		loader:  loader,
		onError: onError,
	}
	if initial != nil {
		s.current.Store(initial)
		s.generation.Store(initial.Generation)
	}
	return s
}

// Current returns the latest committed snapshot, or nil before the first
// successful load.
func (s *Store) Current() *Snapshot {
	return s.current.Load()
}

// Reload loads a fresh snapshot and atomically publishes it.
//
// On any loader error (or a nil snapshot) the previously committed snapshot
// is retained, the error is reported to the error handler, and the error is
// returned to the caller. The store never enters an empty-rule state as a
// result of a failed reload.
func (s *Store) Reload(ctx context.Context) (*Snapshot, error) {
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()

	snapshot, err := s.loader(ctx)
	if err != nil {
		s.reportError(err)
		return s.Current(), err
	}
	if snapshot == nil {
		err := errors.New("rules loader returned a nil snapshot")
		s.reportError(err)
		return s.Current(), err
	}

	snapshot.Generation = s.generation.Add(1)
	if snapshot.LoadedAt.IsZero() {
		snapshot.LoadedAt = time.Now()
	}
	s.current.Store(snapshot)
	return snapshot, nil
}

// Publish installs an externally built snapshot and assigns it the next
// generation. It is primarily used by tests and bootstrap code.
func (s *Store) Publish(snapshot *Snapshot) *Snapshot {
	if snapshot == nil {
		return s.Current()
	}
	snapshot.Generation = s.generation.Add(1)
	if snapshot.LoadedAt.IsZero() {
		snapshot.LoadedAt = time.Now()
	}
	s.current.Store(snapshot)
	return snapshot
}

// reportError fans a reload failure out to the handler without ever panicking
// the reload path.
func (s *Store) reportError(err error) {
	if s.onError == nil {
		return
	}
	func() {
		defer func() { _ = recover() }()
		s.onError(err)
	}()
}
