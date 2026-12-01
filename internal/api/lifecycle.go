package api

import (
	"context"
	"sync"
	"sync/atomic"
)

// appendLifecycle is the single state axis shared by /ready, /api/append and the shutdown flow.
//
// Draining flips atomically: once it is true, /ready reports unavailable and new append requests
// are rejected before they open any DuckDB resource. Appends already accepted stay registered in
// the in-flight WaitGroup so shutdown can wait for them to finish (commit or roll back) within its
// timeout, guaranteeing no write lands after shutdown completes.
type appendLifecycle struct {
	draining atomic.Bool

	// mu guards accepted. The WaitGroup alone cannot answer "is anything still starting?".
	mu       sync.Mutex
	wg       sync.WaitGroup
	accepted int64
}

var lifecycle = &appendLifecycle{}

// SetDraining moves the service into (or out of) drain mode. It is safe to call concurrently with
// append requests. Entering drain never interrupts an accepted request; it only stops new ones from
// being admitted and flips /ready to unavailable.
func SetDraining(v bool) {
	lifecycle.setDraining(v)
}

func (l *appendLifecycle) setDraining(v bool) {
	l.draining.Store(v)
}

// IsDraining reports whether the service is in drain mode.
func IsDraining() bool {
	return lifecycle.draining.Load()
}

// admit registers a new append request. It returns false when the service is draining, in which
// case the caller must reject the request without touching DuckDB. Every successful admit must be
// paired with exactly one finish.
func (l *appendLifecycle) admit() bool {
	if l.draining.Load() {
		return false
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	// Re-check under the lock so a concurrent SetDraining(true) cannot race the admission.
	if l.draining.Load() {
		return false
	}
	l.accepted++
	l.wg.Add(1)
	return true
}

func (l *appendLifecycle) finish() {
	l.mu.Lock()
	l.accepted--
	l.mu.Unlock()
	l.wg.Done()
}

// inFlight returns the number of currently accepted append requests.
func (l *appendLifecycle) inFlight() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.accepted
}

// wait blocks until every accepted append request has finished, or ctx expires. It returns nil on
// a clean drain and ctx.Err() on timeout.
func (l *appendLifecycle) wait(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		l.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// WaitForAppends blocks until every accepted append request finishes or ctx expires. It returns the
// number still running (zero means a clean drain). The shutdown flow passes its own bounded context
// so accepted appends get exactly the remaining shutdown budget, never a fresh one.
func WaitForAppends(ctx context.Context) (remaining int64) {
	if err := lifecycle.wait(ctx); err != nil {
		return lifecycle.inFlight()
	}
	return 0
}

// InFlightAppends returns the number of append requests currently accepted but not finished.
func InFlightAppends() int64 {
	return lifecycle.inFlight()
}
