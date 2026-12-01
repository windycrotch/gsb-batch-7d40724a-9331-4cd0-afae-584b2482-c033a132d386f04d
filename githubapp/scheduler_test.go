// Copyright 2020 Palantir Technologies, Inc.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package githubapp

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rcrowley/go-metrics"
)

// AsyncHandler is a configurable EventHandler for scheduler tests.
type AsyncHandler struct {
	Called chan bool
	Error  error

	mu      sync.Mutex
	cond    *sync.Cond
	blocked bool

	started int32
	ids     []string
}

func (h *AsyncHandler) Handles() []string { return []string{"ping"} }

func (h *AsyncHandler) Handle(ctx context.Context, eventType, id string, payload []byte) error {
	atomic.AddInt32(&h.started, 1)
	h.mu.Lock()
	h.ids = append(h.ids, id)
	blocked := h.blocked
	h.mu.Unlock()

	if blocked {
		h.mu.Lock()
		for h.blocked {
			h.cond.Wait()
		}
		h.mu.Unlock()
	}
	if h.Called != nil {
		h.Called <- true
	}
	return h.Error
}

// Block makes every subsequent Handle call wait until Release is called.
func (h *AsyncHandler) Block() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cond == nil {
		h.cond = sync.NewCond(&h.mu)
	}
	h.blocked = true
}

// Release unblocks waiting Handle calls and keeps the handler unblocked.
func (h *AsyncHandler) Release() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.cond == nil {
		h.cond = sync.NewCond(&h.mu)
	}
	h.blocked = false
	h.cond.Broadcast()
}

func (h *AsyncHandler) Started() int {
	return int(atomic.LoadInt32(&h.started))
}

func (h *AsyncHandler) IDs() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	ids := make([]string, len(h.ids))
	copy(ids, h.ids)
	return ids
}

// waitUntilIdle blocks until the scheduler has no accepted dispatch left in
// its active set. It is used to wait for a delivery to fully end, including
// release of its delivery ID, before redelivering.
func waitUntilIdle(t *testing.T, timeout time.Duration, s *scheduler) {
	t.Helper()
	waitUntil(t, timeout, func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return len(s.active) == 0
	}, "scheduler did not become idle")
}

// lifecycleRecorder collects every lifecycle callback for assertions.
type lifecycleRecorder struct {
	mu     sync.Mutex
	events []lifecycleEvent
}

type lifecycleEvent struct {
	id        string
	lifecycle DispatchLifecycle
}

func (r *lifecycleRecorder) callback() LifecycleCallback {
	return func(ctx context.Context, d Dispatch, lifecycle DispatchLifecycle) {
		r.mu.Lock()
		defer r.mu.Unlock()
		r.events = append(r.events, lifecycleEvent{id: d.DeliveryID, lifecycle: lifecycle})
	}
}

func (r *lifecycleRecorder) lifecycles(id string) []DispatchLifecycle {
	r.mu.Lock()
	defer r.mu.Unlock()
	var out []DispatchLifecycle
	for _, e := range r.events {
		if e.id == id {
			out = append(out, e.lifecycle)
		}
	}
	return out
}

func (r *lifecycleRecorder) count(l DispatchLifecycle) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for _, e := range r.events {
		if e.lifecycle == l {
			n++
		}
	}
	return n
}

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatalf("condition not met within %v: %s", timeout, msg)
}

func TestAsyncScheduler(t *testing.T) {
	const timeout = 5 * time.Second

	t.Run("callsHandler", func(t *testing.T) {
		s := AsyncScheduler()
		h := &AsyncHandler{Called: make(chan bool, 1)}

		if err := s.Schedule(context.Background(), Dispatch{
			Handler: h,
		}); err != nil {
			t.Fatalf("unexpected error scheduling dispatch: %v", err)
		}

		called := false
		select {
		case called = <-h.Called:
		case <-time.After(timeout):
		}

		if !called {
			t.Fatalf("handler was not called after %v", timeout)
		}
	})

	t.Run("errorCallback", func(t *testing.T) {
		errc := make(chan error, 1)
		cb := func(ctx context.Context, d Dispatch, err error) {
			errc <- err
		}

		s := AsyncScheduler(WithAsyncErrorCallback(cb))
		h := &AsyncHandler{Called: make(chan bool, 1), Error: errors.New("handler error")}

		if err := s.Schedule(context.Background(), Dispatch{
			Handler: h,
		}); err != nil {
			t.Fatalf("unexpected error scheduling dispatch: %v", err)
		}

		var herr error
		select {
		case herr = <-errc:
		case <-time.After(timeout):
		}

		if herr == nil {
			t.Fatalf("handler did not report an error after %v", timeout)
		}
	})

	t.Run("lifecycleQueuedAndCompleted", func(t *testing.T) {
		var rec lifecycleRecorder
		s := AsyncScheduler(WithLifecycleCallback(rec.callback()))
		h := &AsyncHandler{Called: make(chan bool, 1)}

		if err := s.Schedule(context.Background(), Dispatch{
			Handler:    h,
			DeliveryID: "d1",
		}); err != nil {
			t.Fatalf("unexpected error scheduling dispatch: %v", err)
		}

		waitUntil(t, timeout, func() bool {
			ls := rec.lifecycles("d1")
			return len(ls) == 2 && ls[0] == LifecycleQueued && ls[1] == LifecycleCompleted
		}, "expected queued then completed lifecycle")
	})

	t.Run("rejectsDuplicateWhileInFlightAndRerunsAfterCompletion", func(t *testing.T) {
		var rec lifecycleRecorder
		s := AsyncScheduler(WithLifecycleCallback(rec.callback())).(*asyncScheduler)
		h := &AsyncHandler{Called: make(chan bool, 4)}
		h.Block()

		d := Dispatch{Handler: h, DeliveryID: "dup"}
		if err := s.Schedule(context.Background(), d); err != nil {
			t.Fatalf("unexpected error scheduling first dispatch: %v", err)
		}
		waitUntil(t, timeout, func() bool { return h.Started() == 1 }, "first delivery did not start")

		// A second delivery with the same ID must be rejected, not executed.
		if err := s.Schedule(context.Background(), d); !errors.Is(err, ErrDuplicateDelivery) {
			t.Fatalf("expected ErrDuplicateDelivery, but got: %v", err)
		}
		// And a third one is rejected too.
		if err := s.Schedule(context.Background(), d); !errors.Is(err, ErrDuplicateDelivery) {
			t.Fatalf("expected ErrDuplicateDelivery, but got: %v", err)
		}

		// End the first execution and wait until its delivery ID is fully
		// released so the same ID can be scheduled again.
		h.Release()
		waitUntilIdle(t, timeout, &s.scheduler)

		// After completion the same ID is a new event and runs again.
		h.Block()
		if err := s.Schedule(context.Background(), d); err != nil {
			t.Fatalf("expected re-delivery after completion to schedule, but got: %v", err)
		}
		waitUntil(t, timeout, func() bool { return h.Started() == 2 }, "re-delivery after completion did not run")
		h.Release()

		if got := rec.count(LifecycleDuplicateRejected); got != 2 {
			t.Fatalf("expected 2 duplicate_rejected lifecycle events, got %d", got)
		}
		if ids := h.IDs(); len(ids) != 2 || ids[0] != "dup" || ids[1] != "dup" {
			t.Fatalf("expected exactly two executions of dup, got %v", ids)
		}
	})

	t.Run("errorReportedOncePerDelivery", func(t *testing.T) {
		var callbackCount atomic.Int32
		cb := func(ctx context.Context, d Dispatch, err error) {
			callbackCount.Add(1)
		}
		s := AsyncScheduler(WithAsyncErrorCallback(cb))
		h := &AsyncHandler{Called: make(chan bool, 1), Error: errors.New("boom")}

		if err := s.Schedule(context.Background(), Dispatch{
			Handler:    h,
			DeliveryID: "err",
		}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		<-h.Called
		time.Sleep(50 * time.Millisecond)

		if got := callbackCount.Load(); got != 1 {
			t.Fatalf("expected exactly one error callback, got %d", got)
		}
	})

	t.Run("shutdownRejectsNewAndWaitsForInFlight", func(t *testing.T) {
		s := AsyncScheduler().(*asyncScheduler)
		h := &AsyncHandler{Called: make(chan bool, 1)}
		h.Block()

		if err := s.Schedule(context.Background(), Dispatch{
			Handler:    h,
			DeliveryID: "inflight",
		}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		waitUntil(t, timeout, func() bool { return h.Started() == 1 }, "delivery did not start")

		shutdownReturned := make(chan struct{})
		go func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			s.Shutdown(shutdownCtx)
			close(shutdownReturned)
		}()

		// Wait deterministically until Shutdown closes the entry point, rather
		// than racing it with repeated scheduling attempts.
		waitUntil(t, timeout, s.isShuttingDown, "scheduler did not start shutting down")

		// While shut down, new events are refused with the shutdown error and
		// never executed.
		if err := s.Schedule(context.Background(), Dispatch{Handler: h, DeliveryID: "new"}); !errors.Is(err, ErrSchedulerShuttingDown) {
			t.Fatalf("expected ErrSchedulerShuttingDown, got: %v", err)
		}

		select {
		case <-shutdownReturned:
			t.Fatalf("Shutdown returned before in-flight handler finished")
		case <-time.After(50 * time.Millisecond):
		}

		h.Release()
		select {
		case <-shutdownReturned:
		case <-time.After(timeout):
			t.Fatalf("Shutdown did not return after handler finished")
		}

		if h.Started() != 1 {
			t.Fatalf("rejected delivery must not execute, handler started %d times", h.Started())
		}

		// Idempotent: a second Shutdown returns immediately.
		s.Shutdown(context.Background())
		if err := s.Schedule(context.Background(), Dispatch{Handler: h, DeliveryID: "new2"}); !errors.Is(err, ErrSchedulerShuttingDown) {
			t.Fatalf("expected ErrSchedulerShuttingDown after shutdown, got: %v", err)
		}
	})
}

func TestQueueAsyncScheduler(t *testing.T) {
	const timeout = 5 * time.Second

	t.Run("callsHandler", func(t *testing.T) {
		s := QueueAsyncScheduler(1, 1)
		h := &AsyncHandler{Called: make(chan bool, 1)}

		if err := s.Schedule(context.Background(), Dispatch{
			Handler: h,
		}); err != nil {
			t.Fatalf("unexpected error scheduling dispatch: %v", err)
		}

		called := false
		select {
		case called = <-h.Called:
		case <-time.After(timeout):
		}

		if !called {
			t.Fatalf("handler was not called after %v", timeout)
		}
	})

	t.Run("errorCallback", func(t *testing.T) {
		errc := make(chan error, 1)
		cb := func(ctx context.Context, d Dispatch, err error) {
			errc <- err
		}

		s := QueueAsyncScheduler(1, 1, WithAsyncErrorCallback(cb))
		h := &AsyncHandler{Called: make(chan bool, 1), Error: errors.New("handler error")}

		if err := s.Schedule(context.Background(), Dispatch{
			Handler: h,
		}); err != nil {
			t.Fatalf("unexpected error scheduling dispatch: %v", err)
		}

		var herr error
		select {
		case herr = <-errc:
		case <-time.After(timeout):
		}

		if herr == nil {
			t.Fatalf("handler did not report an error after %v", timeout)
		}
	})

	t.Run("rejectEventsWhenFull", func(t *testing.T) {
		var rec lifecycleRecorder
		// With a single worker, the accepted event occupies the worker; the
		// remaining event fills the single buffered slot, so a third dispatch
		// has nowhere to go and must be rejected for capacity.
		s := QueueAsyncScheduler(1, 1, WithLifecycleCallback(rec.callback())).(*queueScheduler)
		h := &AsyncHandler{Called: make(chan bool, 4)}
		h.Block()
		ctx := context.Background()

		if err := s.Schedule(ctx, Dispatch{Handler: h, DeliveryID: "cap-running"}); err != nil {
			t.Fatalf("unexpected error scheduling first dispatch: %v", err)
		}
		waitUntil(t, timeout, func() bool { return h.Started() == 1 }, "first delivery did not start")

		// Now that the worker is occupied, fill the buffered slot.
		if err := s.Schedule(ctx, Dispatch{Handler: h, DeliveryID: "cap-queued"}); err != nil {
			t.Fatalf("unexpected error filling the queue: %v", err)
		}

		err := s.Schedule(ctx, Dispatch{Handler: h, DeliveryID: "cap-rejected"})
		if !errors.Is(err, ErrCapacityExceeded) {
			t.Fatalf("expected ErrCapacityExceeded, but got: %v", err)
		}

		// A rejected delivery must never execute.
		h.Release()
		waitUntil(t, timeout, func() bool { return h.Started() == 2 }, "queued deliveries did not finish")
		time.Sleep(50 * time.Millisecond)
		if h.Started() != 2 {
			t.Fatalf("rejected delivery was executed: %d starts", h.Started())
		}
		if h.StartedFor("cap-rejected") {
			t.Fatalf("capacity-rejected delivery must never execute")
		}
		if got := rec.count(LifecycleCapacityRejected); got != 1 {
			t.Fatalf("expected 1 capacity_rejected event, got %d", got)
		}
	})

	t.Run("rejectsDuplicateWhileInFlightAndRerunsAfterCompletion", func(t *testing.T) {
		var rec lifecycleRecorder
		s := QueueAsyncScheduler(4, 2, WithLifecycleCallback(rec.callback())).(*queueScheduler)
		h := &AsyncHandler{Called: make(chan bool, 8)}
		h.Block()

		d := Dispatch{Handler: h, DeliveryID: "qdup"}
		if err := s.Schedule(context.Background(), d); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		waitUntil(t, timeout, func() bool { return h.Started() == 1 }, "first delivery did not start")

		// While the first delivery executes, duplicates are rejected even
		// though the queue has free capacity.
		if err := s.Schedule(context.Background(), d); !errors.Is(err, ErrDuplicateDelivery) {
			t.Fatalf("expected ErrDuplicateDelivery, got: %v", err)
		}

		h.Release()
		waitUntilIdle(t, timeout, &s.scheduler)

		h.Block()
		if err := s.Schedule(context.Background(), d); err != nil {
			t.Fatalf("expected re-delivery after completion to schedule, got: %v", err)
		}
		waitUntil(t, timeout, func() bool { return h.Started() == 2 }, "re-delivery did not run")
		h.Release()

		if ids := h.IDs(); len(ids) != 2 {
			t.Fatalf("expected exactly two executions, got %v", ids)
		}
		if got := rec.count(LifecycleDuplicateRejected); got != 1 {
			t.Fatalf("expected 1 duplicate_rejected event, got %d", got)
		}
	})

	t.Run("shutdownDrainsQueuedEventsBeforeDeadline", func(t *testing.T) {
		var rec lifecycleRecorder
		s := QueueAsyncScheduler(10, 1, WithLifecycleCallback(rec.callback())).(*queueScheduler)
		// One blocked worker event plus several queued events, each with a
		// distinct delivery ID.
		h := &AsyncHandler{Called: make(chan bool, 16)}
		h.Block()
		ctx := context.Background()

		for i := range 5 {
			if err := s.Schedule(ctx, Dispatch{
				Handler:    h,
				DeliveryID: "drain-" + string(rune('a'+i)),
			}); err != nil {
				t.Fatalf("unexpected error scheduling %d: %v", i, err)
			}
		}
		waitUntil(t, timeout, func() bool { return h.Started() == 1 }, "first delivery did not start")

		shutdownDone := make(chan struct{})
		go func() {
			shutdownCtx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			s.Shutdown(shutdownCtx)
			close(shutdownDone)
		}()

		// Wait deterministically for the entry point to close, then confirm a
		// request during shutdown gets the shutdown error rather than capacity.
		waitUntil(t, timeout, s.isShuttingDown, "scheduler did not start shutting down")
		if err := s.Schedule(ctx, Dispatch{Handler: h, DeliveryID: "late"}); !errors.Is(err, ErrSchedulerShuttingDown) {
			t.Fatalf("expected ErrSchedulerShuttingDown during shutdown, got: %v", err)
		}

		// Release the worker; every queued event should execute before Shutdown
		// returns.
		h.Release()
		select {
		case <-shutdownDone:
		case <-time.After(timeout):
			t.Fatalf("Shutdown did not return after queue drained")
		}

		if h.Started() != 5 {
			t.Fatalf("expected all 5 queued deliveries to execute, got %d starts", h.Started())
		}
		if got := rec.count(LifecycleNotExecuted); got != 0 {
			t.Fatalf("expected no not-executed deliveries, got %d", got)
		}
		if got := rec.count(LifecycleShutdownRejected); got != 1 {
			t.Fatalf("expected 1 shutdown_rejected delivery, got %d", got)
		}
		if h.StartedFor("late") {
			t.Fatalf("delivery rejected during shutdown must not execute")
		}
	})

	t.Run("shutdownMarksQueuedEventsNotExecutedAfterDeadline", func(t *testing.T) {
		var rec lifecycleRecorder
		s := QueueAsyncScheduler(10, 1, WithLifecycleCallback(rec.callback())).(*queueScheduler)
		h := &AsyncHandler{Called: make(chan bool, 16)}
		h.Block()
		ctx := context.Background()

		const total = 5
		for i := range total {
			if err := s.Schedule(ctx, Dispatch{
				Handler:    h,
				DeliveryID: "dead-" + string(rune('a'+i)),
			}); err != nil {
				t.Fatalf("unexpected error scheduling %d: %v", i, err)
			}
		}
		waitUntil(t, timeout, func() bool { return h.Started() == 1 }, "first delivery did not start")

		// Shutdown with a short deadline: the blocked worker never finishes in
		// time, so the four queued events cannot start.
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		s.Shutdown(shutdownCtx)
		cancel()

		if got := rec.count(LifecycleNotExecuted); got != total-1 {
			t.Fatalf("expected %d not_executed deliveries, got %d", total-1, got)
		}
		if h.Started() != 1 {
			t.Fatalf("only the single in-flight delivery may start, got %d", h.Started())
		}

		// Marked events must never run, even after the worker is unblocked.
		h.Release()
		time.Sleep(100 * time.Millisecond)
		if h.Started() != 1 {
			t.Fatalf("not-executed deliveries ran after being marked: %d starts", h.Started())
		}

		// New events remain rejected after a deadline-driven shutdown.
		if err := s.Schedule(ctx, Dispatch{Handler: h, DeliveryID: "after"}); !errors.Is(err, ErrSchedulerShuttingDown) {
			t.Fatalf("expected ErrSchedulerShuttingDown, got: %v", err)
		}
	})

	t.Run("shutdownIsIdempotent", func(t *testing.T) {
		s := QueueAsyncScheduler(2, 1).(*queueScheduler)
		h := &AsyncHandler{Called: make(chan bool, 2)}
		h.Block()
		if err := s.Schedule(context.Background(), Dispatch{Handler: h, DeliveryID: "x"}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		waitUntil(t, timeout, func() bool { return h.Started() == 1 }, "delivery did not start")

		go func() {
			time.Sleep(50 * time.Millisecond)
			h.Release()
		}()
		s.Shutdown(context.Background())
		s.Shutdown(context.Background())
	})
}

// StartedFor reports whether a handler execution observed the given delivery
// ID.
func (h *AsyncHandler) StartedFor(id string) bool {
	for _, seen := range h.IDs() {
		if seen == id {
			return true
		}
	}
	return false
}

func TestQueueAsyncSchedulerMetrics(t *testing.T) {
	const timeout = 5 * time.Second

	reg := metrics.NewRegistry()
	s := QueueAsyncScheduler(4, 1, WithSchedulingMetrics(reg)).(*queueScheduler)
	h := &AsyncHandler{Called: make(chan bool, 8)}
	h.Block()

	// One executing, one queued.
	for _, id := range []string{"m-run", "m-queued"} {
		if err := s.Schedule(context.Background(), Dispatch{Handler: h, DeliveryID: id}); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
	}
	waitUntil(t, timeout, func() bool { return h.Started() == 1 }, "delivery did not start")

	queueGauge := reg.Get(MetricsKeyQueueLength).(metrics.Gauge)
	workerGauge := reg.Get(MetricsKeyActiveWorkers).(metrics.Gauge)
	inflightGauge := reg.Get(MetricsKeyInFlight).(metrics.Gauge)
	droppedCounter := reg.Get(MetricsKeyDroppedEvents).(metrics.Counter)
	duplicateCounter := reg.Get(MetricsKeyDuplicateEvent).(metrics.Counter)

	if got := queueGauge.Value(); got != 1 {
		t.Errorf("queue length: expected 1, got %d", got)
	}
	if got := workerGauge.Value(); got != 1 {
		t.Errorf("active workers: expected 1, got %d", got)
	}
	if got := inflightGauge.Value(); got != 2 {
		t.Errorf("in-flight deliveries: expected 2, got %d", got)
	}

	// A duplicate and a capacity rejection move their respective counters.
	if err := s.Schedule(context.Background(), Dispatch{Handler: h, DeliveryID: "m-run"}); !errors.Is(err, ErrDuplicateDelivery) {
		t.Fatalf("expected ErrDuplicateDelivery, got %v", err)
	}
	if got := duplicateCounter.Count(); got != 1 {
		t.Errorf("duplicate counter: expected 1, got %d", got)
	}

	// Fill the four buffered slots (one already used), then overflow.
	for i := range 3 {
		if err := s.Schedule(context.Background(), Dispatch{
			Handler:    h,
			DeliveryID: "m-fill-" + string(rune('a'+i)),
		}); err != nil {
			t.Fatalf("unexpected error filling queue: %v", err)
		}
	}
	if err := s.Schedule(context.Background(), Dispatch{Handler: h, DeliveryID: "m-overflow"}); !errors.Is(err, ErrCapacityExceeded) {
		t.Fatalf("expected ErrCapacityExceeded, got %v", err)
	}
	if got := droppedCounter.Count(); got != 1 {
		t.Errorf("dropped counter: expected 1, got %d", got)
	}

	// Drain and shut down; the not-executed counter stays zero because every
	// accepted entry completes before the (background) deadline.
	h.Release()
	waitUntil(t, timeout, func() bool { return h.Started() == 5 }, "queued deliveries did not complete")

	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	s.Shutdown(ctx)

	if got := inflightGauge.Value(); got != 0 {
		t.Errorf("in-flight after shutdown: expected 0, got %d", got)
	}
	if got := reg.Get(MetricsKeyNotExecuted).(metrics.Counter).Count(); got != 0 {
		t.Errorf("not-executed counter: expected 0, got %d", got)
	}
}
