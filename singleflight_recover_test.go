package main

import (
	"errors"
	"sync"
	"testing"
)

type panicCall struct {
	wg  sync.WaitGroup
	err error
}

// TestSingleFlightLeaderPanicConvergesForWaiters: if the leader of a coalesced
// upstream resolution panics, every concurrent waiter must still receive an
// error response rather than hanging or re-panicking. This mirrors the
// recovery wrapper installed in serveFromUpstream.
func TestSingleFlightLeaderPanicConvergesForWaiters(t *testing.T) {
	var g = struct {
		mu sync.Mutex
		m  map[string]*panicCall
	}{m: make(map[string]*panicCall)}

	// Minimal singleflight-like semantics with panic recovery built in.
	do := func(key string, fn func() error) error {
		g.mu.Lock()
		if c, ok := g.m[key]; ok {
			g.mu.Unlock()
			c.wg.Wait()
			return c.err
		}
		c := &panicCall{}
		c.wg.Add(1)
		g.m[key] = c
		g.mu.Unlock()

		func() {
			defer func() {
				if rec := recover(); rec != nil {
					c.err = errors.New("upstream resolution aborted")
				}
				g.mu.Lock()
				delete(g.m, key)
				g.mu.Unlock()
				c.wg.Done()
			}()
			c.err = fn()
		}()
		return c.err
	}

	const waiters = 8
	var wg sync.WaitGroup
	errs := make(chan error, waiters)
	start := make(chan struct{})
	for i := 0; i < waiters; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			errs <- do("same-client-miss", func() error { panic("boom") })
		}()
	}
	close(start)
	wg.Wait()
	close(errs)

	for err := range errs {
		if err == nil {
			t.Fatal("waiter must receive an error after leader panic")
		}
	}
}
