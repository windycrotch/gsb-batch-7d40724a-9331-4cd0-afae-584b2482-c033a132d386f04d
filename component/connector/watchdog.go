package connector

import (
	"sync"
	"time"
)

// Watchdog is a resettable one-shot timeout used for heartbeat expiry.
//
// A connection arms the watchdog with the configured idle timeout
// (heartbeat interval multiplied by the configured factor). Every incoming
// heartbeat calls Reset, which schedules a fresh deadline and bumps an epoch.
// A timer callback carries the epoch it was scheduled with; if a previous
// deadline's callback races with a Reset (the old time.Timer may already have
// fired its callback goroutine before Stop returns), the stale callback is
// ignored because its epoch no longer matches. This guarantees that only a
// deadline that was actually reached without a renewing heartbeat triggers
// the timeout action.
type Watchdog struct {
	mu        sync.Mutex
	timeout   time.Duration
	epoch     uint64
	stopped   bool
	timer     *time.Timer
	onTimeout func()
}

// NewWatchdog creates a watchdog that invokes onTimeout after timeout has
// elapsed since the last Reset/Arm. A non-positive timeout is treated as one
// second to avoid an immediate zero-duration timer.
func NewWatchdog(timeout time.Duration, onTimeout func()) *Watchdog {
	if timeout <= 0 {
		timeout = time.Second
	}
	return &Watchdog{
		timeout:   timeout,
		onTimeout: onTimeout,
	}
}

// Timeout returns the configured deadline.
func (w *Watchdog) Timeout() time.Duration {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.timeout
}

// Arm starts the first deadline.
func (w *Watchdog) Arm() {
	w.Reset()
}

// Reset renews the deadline to w.timeout from now. It is safe to call from the
// connection read goroutine while the timeout callback runs on a timer
// goroutine.
func (w *Watchdog) Reset() {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.stopped = false
	w.epoch++
	epoch := w.epoch
	if w.timer != nil {
		w.timer.Stop()
	}
	w.timer = time.AfterFunc(w.timeout, func() {
		w.fire(epoch)
	})
}

// Stop cancels the watchdog. Any callback already in flight becomes a no-op
// via the stopped/epoch check.
func (w *Watchdog) Stop() {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.stopped = true
	w.epoch++
	if w.timer != nil {
		w.timer.Stop()
	}
}

func (w *Watchdog) fire(epoch uint64) {
	w.mu.Lock()
	if w.stopped || epoch != w.epoch {
		w.mu.Unlock()
		return
	}
	cb := w.onTimeout
	w.mu.Unlock()

	if cb != nil {
		cb()
	}
}

// WaitGroupTimeout waits for wg with a bounded budget. It returns true if the
// WaitGroup reached zero before the timeout, false if the budget elapsed
// first. The waiter goroutine is detached; callers must not assume the wg is
// abandoned, but shutdown proceeds regardless so a stuck backend can never
// block the process exit.
func WaitGroupTimeout(wg *sync.WaitGroup, timeout time.Duration) bool {
	if wg == nil {
		return true
	}
	if timeout <= 0 {
		return false
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}
