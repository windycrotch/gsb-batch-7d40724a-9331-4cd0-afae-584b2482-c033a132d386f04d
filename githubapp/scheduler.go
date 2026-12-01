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
	"time"

	"github.com/rcrowley/go-metrics"
	"github.com/rs/zerolog"
)

const (
	MetricsKeyQueueLength    = "github.event.queued"
	MetricsKeyActiveWorkers  = "github.event.workers"
	MetricsKeyInFlight       = "github.event.inflight"
	MetricsKeyEventAge       = "github.event.age"
	MetricsKeyDroppedEvents  = "github.event.dropped"
	MetricsKeyDuplicateEvent = "github.event.duplicate"
	MetricsKeyNotExecuted    = "github.event.notexecuted"
)

const (
	// values from metrics.NewTimer, which match those used by UNIX load averages
	histogramReservoirSize = 1028
	histogramAlpha         = 0.015
)

var (
	// ErrCapacityExceeded is returned when a scheduler cannot accept an event
	// because all of its queue capacity is in use. The dispatch is rejected and
	// is never executed.
	ErrCapacityExceeded = errors.New("scheduler: capacity exceeded")

	// ErrSchedulerShuttingDown is returned when a scheduler has begun shutting
	// down and no longer accepts new events. The dispatch is rejected and is
	// never executed.
	ErrSchedulerShuttingDown = errors.New("scheduler: shutting down")

	// ErrDuplicateDelivery is returned when a delivery with the same ID is
	// already executing. The duplicate dispatch is rejected and is never
	// executed. After the original execution ends, a later delivery with the
	// same ID is scheduled as a new event.
	ErrDuplicateDelivery = errors.New("scheduler: duplicate delivery in progress")
)

// DispatchLifecycle describes the state of a delivery as it moves through an
// asynchronous scheduler.
type DispatchLifecycle string

const (
	// LifecycleQueued marks a delivery that was accepted by the scheduler and
	// is waiting to be executed, or has just started executing.
	LifecycleQueued DispatchLifecycle = "queued"

	// LifecycleCompleted marks a delivery whose handler finished without an
	// error.
	LifecycleCompleted DispatchLifecycle = "completed"

	// LifecycleFailed marks a delivery whose handler returned an error or
	// panicked. The handler error is reported separately through the
	// AsyncErrorCallback, at most once per delivery.
	LifecycleFailed DispatchLifecycle = "failed"

	// LifecycleCapacityRejected marks a delivery that was refused because the
	// scheduler had no queue capacity. A rejected delivery is never executed.
	LifecycleCapacityRejected DispatchLifecycle = "capacity_rejected"

	// LifecycleDuplicateRejected marks a delivery that was refused because
	// another delivery with the same ID is still executing. The rejected
	// duplicate is never executed.
	LifecycleDuplicateRejected DispatchLifecycle = "duplicate_rejected"

	// LifecycleShutdownRejected marks a delivery that was refused because the
	// scheduler was shutting down. The rejected delivery is never executed.
	LifecycleShutdownRejected DispatchLifecycle = "shutdown_rejected"

	// LifecycleNotExecuted marks a delivery that was accepted and queued, but
	// never started because the scheduler shutdown deadline elapsed.
	LifecycleNotExecuted DispatchLifecycle = "not_executed"
)

// Dispatch is a webhook payload and the handler that handles it.
type Dispatch struct {
	Handler EventHandler

	EventType  string
	DeliveryID string
	Payload    []byte
}

// Execute calls the Dispatch's handler with the stored arguments.
func (d Dispatch) Execute(ctx context.Context) error {
	return d.Handler.Handle(ctx, d.EventType, d.DeliveryID, d.Payload)
}

// AsyncErrorCallback is called by an asynchronous scheduler when an event
// handler returns an error or panics. The error from the handler is passed
// directly as the final argument.
//
// If the handler panics, err will be a HandlerPanicError.
type AsyncErrorCallback func(ctx context.Context, d Dispatch, err error)

// DefaultAsyncErrorCallback logs errors.
func DefaultAsyncErrorCallback(ctx context.Context, d Dispatch, err error) {
	defaultAsyncErrorCallback(ctx, d, err)
}

var defaultAsyncErrorCallback = MetricsAsyncErrorCallback(nil)

// MetricsAsyncErrorCallback logs errors and increments an error counter.
func MetricsAsyncErrorCallback(reg metrics.Registry) AsyncErrorCallback {
	return func(ctx context.Context, d Dispatch, err error) {
		zerolog.Ctx(ctx).Error().Err(err).Msg("Unexpected error handling webhook")
		errorCounter(reg, d.EventType).Inc(1)
	}
}

// LifecycleCallback is invoked every time a delivery changes state inside an
// asynchronous scheduler, making the full delivery lifecycle observable:
// from queueing through completion, rejection, or cancellation at shutdown.
type LifecycleCallback func(ctx context.Context, d Dispatch, lifecycle DispatchLifecycle)

// Scheduler is a strategy for executing event handlers.
//
// The Schedule method takes a Dispatch and executes it by calling the handler
// for the payload. The execution may be asynchronous, but the scheduler must
// create a new context in this case. The dispatcher waits for Schedule to
// return before responding to GitHub, so asynchronous schedulers should only
// return errors that happen during scheduling, not during execution.
//
// Schedule may return ErrCapacityExceeded if it cannot schedule or queue new
// events at the time of the call. It may also return ErrSchedulerShuttingDown
// after the scheduler has begun shutting down, or ErrDuplicateDelivery when a
// delivery with the same ID is still executing. Rejected dispatches are never
// executed.
type Scheduler interface {
	Schedule(ctx context.Context, d Dispatch) error
}

// ShutdownScheduler is implemented by schedulers that can stop accepting new
// events and wait for accepted events to finish. Call Shutdown after a process
// stop signal and before the process exits.
type ShutdownScheduler interface {
	// Shutdown stops the scheduler from accepting new events and blocks until
	// all events that already started executing finish, or until ctx is done.
	// Events still waiting in the queue when ctx is done are marked with the
	// LifecycleNotExecuted lifecycle and are never run. New scheduling attempts
	// fail with ErrSchedulerShuttingDown. Shutdown is idempotent.
	Shutdown(ctx context.Context)
}

// SchedulerOption configures properties of a scheduler.
type SchedulerOption func(*scheduler)

// WithAsyncErrorCallback sets the error callback for an asynchronous
// scheduler. If not set, the scheduler uses DefaultAsyncErrorCallback.
func WithAsyncErrorCallback(onError AsyncErrorCallback) SchedulerOption {
	return func(s *scheduler) {
		if onError != nil {
			s.onError = onError
		}
	}
}

// WithLifecycleCallback sets a callback that is invoked for every delivery
// lifecycle transition. If not set, lifecycle changes are only reflected in
// metrics and logs.
func WithLifecycleCallback(onLifecycle LifecycleCallback) SchedulerOption {
	return func(s *scheduler) {
		if onLifecycle != nil {
			s.onLifecycle = onLifecycle
		}
	}
}

// WithSchedulingMetrics enables metrics reporting for schedulers.
func WithSchedulingMetrics(r metrics.Registry) SchedulerOption {
	return func(s *scheduler) {
		metrics.NewRegisteredFunctionalGauge(MetricsKeyQueueLength, r, func() int64 {
			return int64(len(s.queue))
		})
		metrics.NewRegisteredFunctionalGauge(MetricsKeyActiveWorkers, r, func() int64 {
			return atomic.LoadInt64(&s.activeWorkers)
		})
		metrics.NewRegisteredFunctionalGauge(MetricsKeyInFlight, r, func() int64 {
			s.mu.Lock()
			defer s.mu.Unlock()
			return int64(len(s.active))
		})

		sample := metrics.NewExpDecaySample(histogramReservoirSize, histogramAlpha)
		s.eventAge = metrics.NewRegisteredHistogram(MetricsKeyEventAge, r, sample)
		s.dropped = metrics.NewRegisteredCounter(MetricsKeyDroppedEvents, r)
		s.duplicates = metrics.NewRegisteredCounter(MetricsKeyDuplicateEvent, r)
		s.notExecuted = metrics.NewRegisteredCounter(MetricsKeyNotExecuted, r)
	}
}

type queueDispatch struct {
	ctx context.Context
	t   time.Time
	d   Dispatch

	// claimed is set by the first path that takes ownership of the entry:
	// a worker that will execute it, or the shutdown drainer that marks it as
	// not executed after the shutdown deadline elapsed.
	claimed atomic.Bool

	// finalized is set once the entry reaches a terminal state. Exactly one of
	// the worker and the drainer finalizes any given entry.
	finalized atomic.Bool
}

// finalize runs fn only for the first caller. It returns true when the caller
// owns finalization and false when another path already finalized the entry.
func (q *queueDispatch) finalize(fn func()) bool {
	if q.finalized.CompareAndSwap(false, true) {
		fn()
		return true
	}
	return false
}

// core functionality and options for (async) schedulers
type scheduler struct {
	onError     AsyncErrorCallback
	onLifecycle LifecycleCallback

	activeWorkers int64
	queue         chan *queueDispatch

	// mu protects shuttingDown, deadlineReached, and active. A delivery ID is
	// present in active from the moment it is accepted (queued or started)
	// until it reaches a terminal state, which both serializes duplicate
	// deliveries with the same ID and backs the in-flight metric.
	mu              sync.Mutex
	shuttingDown    bool
	deadlineReached bool
	active          map[string]struct{}

	// wg tracks every dispatch that was accepted and has not reached a
	// terminal state, including events still waiting in the queue.
	wg sync.WaitGroup

	eventAge    metrics.Histogram
	dropped     metrics.Counter
	duplicates  metrics.Counter
	notExecuted metrics.Counter
}

// isShuttingDown reports whether the scheduler has stopped accepting new
// events.
func (s *scheduler) isShuttingDown() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.shuttingDown
}

// claimActive reserves a delivery ID for an accepted dispatch. It returns
// false when the scheduler is shutting down or another dispatch with the same
// ID is already queued or executing.
func (s *scheduler) claimActive(d Dispatch) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.shuttingDown {
		return false
	}
	if d.DeliveryID != "" {
		if _, ok := s.active[d.DeliveryID]; ok {
			return false
		}
		s.active[d.DeliveryID] = struct{}{}
	}
	return true
}

// releaseActive removes a delivery from the active set so that a later
// delivery with the same ID can be processed as a new event.
func (s *scheduler) releaseActive(d Dispatch) {
	if d.DeliveryID == "" {
		return
	}
	s.mu.Lock()
	delete(s.active, d.DeliveryID)
	s.mu.Unlock()
}

func (s *scheduler) lifecycle(ctx context.Context, d Dispatch, l DispatchLifecycle) {
	if s.onLifecycle != nil {
		s.onLifecycle(ctx, d, l)
	}
}

func (s *scheduler) incCounter(c metrics.Counter) {
	if c != nil {
		c.Inc(1)
	}
}

// finishQueuedEntry finalizes a queue entry that will not be executed. It is
// safe to call concurrently from a worker and the shutdown drainer; only the
// first call takes effect.
func (s *scheduler) finishQueuedEntry(qd *queueDispatch) {
	qd.finalize(func() {
		s.releaseActive(qd.d)
		s.wg.Done()
		s.incCounter(s.notExecuted)
		s.lifecycle(qd.ctx, qd.d, LifecycleNotExecuted)
	})
}

// safeExecute runs an accepted dispatch and finalizes it exactly once. The
// caller must have already claimed the entry.
func (s *scheduler) safeExecute(ctx context.Context, d Dispatch) {
	var err error
	defer func() {
		atomic.AddInt64(&s.activeWorkers, -1)
		s.releaseActive(d)
		s.wg.Done()

		if r := recover(); r != nil {
			err = HandlerPanicError{
				value: r,
				stack: getStack(1),
			}
		}
		if err != nil {
			s.lifecycle(ctx, d, LifecycleFailed)
			// safeExecute runs at most once for any accepted delivery, so the
			// error is reported exactly once for that delivery.
			if s.onError != nil {
				s.onError(ctx, d, err)
			}
		} else {
			s.lifecycle(ctx, d, LifecycleCompleted)
		}
	}()

	atomic.AddInt64(&s.activeWorkers, 1)
	err = d.Execute(ctx)
}

// DefaultScheduler returns a scheduler that executes handlers in the go
// routine of the caller and returns any error.
func DefaultScheduler() Scheduler {
	return &defaultScheduler{}
}

type defaultScheduler struct{}

func (s *defaultScheduler) Schedule(ctx context.Context, d Dispatch) error {
	return d.Execute(ctx)
}

// AsyncScheduler returns a scheduler that executes handlers in new goroutines.
// Goroutines are not reused and there is no limit on the number created.
//
// Duplicate deliveries with the same DeliveryID are not run concurrently:
// Schedule returns ErrDuplicateDelivery while the original execution is in
// progress. The returned scheduler implements ShutdownScheduler.
func AsyncScheduler(opts ...SchedulerOption) Scheduler {
	s := &asyncScheduler{
		scheduler: scheduler{
			onError: DefaultAsyncErrorCallback,
			active:  make(map[string]struct{}),
		},
	}
	for _, opt := range opts {
		opt(&s.scheduler)
	}
	return s
}

type asyncScheduler struct {
	scheduler
}

func (s *asyncScheduler) Schedule(ctx context.Context, d Dispatch) error {
	if !s.claimActive(d) {
		if s.isShuttingDown() {
			s.incCounter(s.dropped)
			s.lifecycle(ctx, d, LifecycleShutdownRejected)
			return ErrSchedulerShuttingDown
		}
		s.incCounter(s.duplicates)
		s.lifecycle(ctx, d, LifecycleDuplicateRejected)
		return ErrDuplicateDelivery
	}
	s.wg.Add(1)

	s.lifecycle(ctx, d, LifecycleQueued)
	go s.safeExecute(context.WithoutCancel(ctx), d)
	return nil
}

func (s *asyncScheduler) Shutdown(ctx context.Context) {
	s.mu.Lock()
	s.shuttingDown = true
	s.mu.Unlock()

	// Every accepted dispatch in this scheduler is already executing, so there
	// is nothing to mark as not executed. A repeated Shutdown simply waits again
	// for any execution an earlier call's deadline did not cover.
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		// Do not leak the waiter goroutine if the deadline elapsed first.
		go func() { <-done }()
	}
}

// QueueAsyncScheduler returns a scheduler that executes handlers in a fixed
// number of worker goroutines. If no workers are available, events queue until
// the queue is full.
//
// While a delivery is queued or executing, later dispatches with the same
// DeliveryID are rejected with ErrDuplicateDelivery; after it ends, a later
// delivery with the same ID is queued as a new event. The returned scheduler
// implements ShutdownScheduler.
func QueueAsyncScheduler(queueSize int, workers int, opts ...SchedulerOption) Scheduler {
	if queueSize < 0 {
		panic("QueueAsyncScheduler: queue size must be non-negative")
	}
	if workers < 1 {
		panic("QueueAsyncScheduler: worker count must be positive")
	}

	s := &queueScheduler{
		scheduler: scheduler{
			onError: DefaultAsyncErrorCallback,
			queue:   make(chan *queueDispatch, queueSize),
			active:  make(map[string]struct{}),
		},
	}
	for _, opt := range opts {
		opt(&s.scheduler)
	}

	for range workers {
		go s.worker()
	}

	return s
}

type queueScheduler struct {
	scheduler
}

func (s *queueScheduler) worker() {
	for qd := range s.queue {
		if s.eventAge != nil {
			s.eventAge.Update(time.Since(qd.t).Milliseconds())
		}

		// Claim ownership. The drainer claims entries that never started once
		// the shutdown deadline elapsed; the finalized CAS guarantees exactly
		// one path finalizes each entry.
		if !qd.claimed.CompareAndSwap(false, true) {
			continue
		}

		s.mu.Lock()
		deadlineReached := s.deadlineReached
		s.mu.Unlock()

		if deadlineReached {
			s.finishQueuedEntry(qd)
			continue
		}
		s.safeExecute(qd.ctx, qd.d)
	}
}

func (s *queueScheduler) Schedule(ctx context.Context, d Dispatch) error {
	s.mu.Lock()
	shuttingDown := s.shuttingDown
	duplicate := false
	if !shuttingDown && d.DeliveryID != "" {
		if _, ok := s.active[d.DeliveryID]; ok {
			duplicate = true
		}
	}
	if !shuttingDown && !duplicate {
		// Reserve the entry before releasing the lock so the enqueue cannot
		// race a concurrent Shutdown closing the queue.
		if d.DeliveryID != "" {
			s.active[d.DeliveryID] = struct{}{}
		}
	}
	s.mu.Unlock()

	if shuttingDown {
		s.incCounter(s.dropped)
		s.lifecycle(ctx, d, LifecycleShutdownRejected)
		return ErrSchedulerShuttingDown
	}
	if duplicate {
		s.incCounter(s.duplicates)
		s.lifecycle(ctx, d, LifecycleDuplicateRejected)
		return ErrDuplicateDelivery
	}

	qd := &queueDispatch{ctx: context.WithoutCancel(ctx), t: time.Now(), d: d}
	select {
	case s.queue <- qd:
	default:
		s.releaseActive(d)
		s.incCounter(s.dropped)
		s.lifecycle(ctx, d, LifecycleCapacityRejected)
		return ErrCapacityExceeded
	}
	s.wg.Add(1)

	s.lifecycle(ctx, d, LifecycleQueued)
	return nil
}

func (s *queueScheduler) Shutdown(ctx context.Context) {
	s.mu.Lock()
	if !s.shuttingDown {
		s.shuttingDown = true
		close(s.queue)
	}
	s.mu.Unlock()

	s.awaitShutdown(ctx)
}

// awaitShutdown waits for accepted dispatches to reach a terminal state. When
// the context expires first, entries still waiting in the queue are drained and
// explicitly marked as not executed rather than disappearing silently. Entries
// already executing when the deadline elapses are not interrupted; they run to
// completion in the background.
func (s *queueScheduler) awaitShutdown(ctx context.Context) {
	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return
	case <-ctx.Done():
	}

	// The deadline elapsed. From this point on a worker that claims an entry
	// also refuses to start it, so every entry that never begins reaches a
	// terminal state here or in a worker.
	s.mu.Lock()
	s.deadlineReached = true
	s.mu.Unlock()

	// Producers were stopped when Shutdown closed the queue, so an empty
	// channel means no entries can appear later. Entries a worker already
	// pulled are finalized by that worker and are simply absent from the
	// channel here.
	for {
		select {
		case qd, ok := <-s.queue:
			if !ok {
				return
			}
			if !qd.claimed.CompareAndSwap(false, true) {
				// A worker owns the entry and will finalize it.
				continue
			}
			s.finishQueuedEntry(qd)
		default:
			// All buffered entries have been claimed; any remaining accepted
			// dispatch is already executing and finishes in the background.
			return
		}
	}
}
