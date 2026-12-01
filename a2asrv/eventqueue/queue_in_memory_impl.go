// Copyright 2025 The A2A Authors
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

package eventqueue

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

// deliveryRetryInterval bounds how long a delivery waits between attempts when
// a subscriber's buffer is full. It keeps a slow subscriber responsive to its
// connection being closed without busy-spinning the CPU.
const deliveryRetryInterval = time.Millisecond

// unregisterBuffer bounds the unregister channel. It must be buffered so that
// Close can record an unregistration even while the broker goroutine is busy;
// the register channel stays unbuffered to preserve the guarantee that connect
// returns only after the connection is registered.
const unregisterBuffer = 256

type broadcast struct {
	sender     *inMemoryQueue // sender does not receive its own broadcasts
	payload    *Message
	dispatched chan struct{} // closed after all recipients accepted the broadcast
	// aborted is set when the broker is destroyed while this broadcast is still
	// in flight, so a blocked Write unblocks with ErrQueueClosed.
	aborted atomic.Bool

	finishOnce sync.Once
}

// finish closes dispatched exactly once, marking it aborted when requested.
func (b *broadcast) finish(aborted bool) {
	b.finishOnce.Do(func() {
		if aborted {
			b.aborted.Store(true)
		}
		close(b.dispatched)
	})
}

// inMemoryEventBroker manages a goroutine which acts as an event bus for
// registered queues. Each registered queue owns a dedicated delivery goroutine
// so that a slow or abandoned subscriber can only block itself and never the
// broker or the other subscribers.
type inMemoryEventBroker struct {
	registered     map[*inMemoryQueue]*subscriber
	destroySignal  chan struct{} // used to request broker destruction
	destroyed      chan struct{} // closed after broker is destroyed
	registerChan   chan *subscriber
	unregisterChan chan *inMemoryQueue
	broadcastChan  chan *broadcast

	// inFlight tracks broadcasts whose delivery has not fully completed. The
	// mutex only guards the slice and is never held during a delivery, so it
	// cannot deadlock. It lets broker destruction abort blocked writers.
	inFlightMu sync.Mutex
	inFlight   map[*broadcast]struct{}

	queueBufferSize int
}

func newInMemoryEventBroker(queueBufferSize int) *inMemoryEventBroker {
	broker := &inMemoryEventBroker{
		registered:      make(map[*inMemoryQueue]*subscriber),
		registerChan:    make(chan *subscriber),
		unregisterChan:  make(chan *inMemoryQueue, unregisterBuffer),
		broadcastChan:   make(chan *broadcast),
		destroySignal:   make(chan struct{}),
		destroyed:       make(chan struct{}),
		inFlight:        make(map[*broadcast]struct{}),
		queueBufferSize: queueBufferSize,
	}
	go broker.run()
	return broker
}

func (b *inMemoryEventBroker) run() {
	defer func() {
		for _, sub := range b.registered {
			b.shutdownSubscriber(sub)
		}
		// Abort every broadcast still in flight so blocked Write calls return
		// ErrQueueClosed instead of waiting on a dispatched channel that the
		// now-stopped broker would never close.
		b.inFlightMu.Lock()
		pending := b.inFlight
		b.inFlight = nil
		b.inFlightMu.Unlock()
		for bc := range pending {
			bc.finish(true)
		}
		close(b.destroyed)
	}()

	for {
		select {
		case bc := <-b.broadcastChan:
			b.track(bc)
			b.fanOut(bc)
		case sub := <-b.registerChan:
			b.registered[sub.queue] = sub
		case q := <-b.unregisterChan:
			// fanOut may have shut down a closed subscriber already, so
			// unregistration is idempotent.
			if sub, ok := b.registered[q]; ok {
				delete(b.registered, q)
				b.shutdownSubscriber(sub)
			}
		case <-b.destroySignal:
			return
		}
	}
}

func (b *inMemoryEventBroker) track(bc *broadcast) {
	b.inFlightMu.Lock()
	b.inFlight[bc] = struct{}{}
	b.inFlightMu.Unlock()
}

func (b *inMemoryEventBroker) untrack(bc *broadcast) {
	b.inFlightMu.Lock()
	delete(b.inFlight, bc)
	b.inFlightMu.Unlock()
}

// fanOut hands the broadcast to every registered subscriber other than the
// sender and waits until each delivery goroutine has accepted or rejected it.
// Because every recipient delivers on its own goroutine, one full or closed
// subscriber cannot delay delivery to the others.
func (b *inMemoryEventBroker) fanOut(bc *broadcast) {
	var recipients []*subscriber
	for q, sub := range b.registered {
		if q == bc.sender {
			continue
		}
		recipients = append(recipients, sub)
	}
	if len(recipients) == 0 {
		b.untrack(bc)
		bc.finish(false)
		return
	}

	var remaining atomic.Int32
	remaining.Store(int32(len(recipients)))
	for _, sub := range recipients {
		sub := sub
		go func() {
			sub.deliver(bc)
			if remaining.Add(-1) == 0 {
				b.untrack(bc)
				bc.finish(false)
			}
		}()
	}
}

func (b *inMemoryEventBroker) connect() (*inMemoryQueue, error) {
	conn := &inMemoryQueue{
		broker:     b,
		closedChan: make(chan struct{}),
		eventsChan: make(chan *Message, b.queueBufferSize),
	}
	sub := newSubscriber(conn)
	select {
	case <-b.destroyed:
		return nil, errors.New("broker destroyed")
	case b.registerChan <- sub:
	}
	return conn, nil
}

// shutdownSubscriber terminates a subscriber's delivery goroutine and closes
// its event channel so pending Read calls return ErrQueueClosed.
func (b *inMemoryEventBroker) shutdownSubscriber(sub *subscriber) {
	sub.shutdown()
}

func (b *inMemoryEventBroker) destroy() {
	select {
	case <-b.destroyed: // already destroyed
		return
	case b.destroySignal <- struct{}{}: // send destroy signal
	}
	<-b.destroyed
}

// subscriber owns one connection's event channel and the goroutine that pushes
// broadcasts into it.
type subscriber struct {
	queue *inMemoryQueue

	// sendMu guards the non-blocking channel send against shutdown closing the
	// channel. A delivery only ever holds the read lock for the duration of a
	// single non-blocking send, so shutdown can take the write lock promptly
	// even when the subscriber's buffer is full and deliveries keep retrying.
	sendMu sync.RWMutex

	closeOnce sync.Once
	// done is closed when the connection is shut down (explicit Close or
	// broker destruction), releasing a delivery retry loop on a full buffer.
	done chan struct{}
	// shuttingDown is set before the event channel is closed so deliveries can
	// stop without sending on a closed channel.
	shuttingDown atomic.Bool
}

func newSubscriber(q *inMemoryQueue) *subscriber {
	return &subscriber{queue: q, done: make(chan struct{})}
}

// deliver pushes one broadcast into the subscriber's buffered event channel.
// It blocks while the buffer is full but gives up as soon as the connection is
// shut down, so a slow subscriber never leaks a goroutine or stalls the
// broadcast's other recipients.
//
// Every send is non-blocking and performed under the read lock; shutdown takes
// the write lock before closing the channel, guaranteeing a send never targets
// a closed channel.
func (s *subscriber) deliver(bc *broadcast) {
	ticker := time.NewTicker(deliveryRetryInterval)
	defer ticker.Stop()
	for {
		if s.shuttingDown.Load() {
			return
		}

		sent := false
		s.sendMu.RLock()
		if !s.shuttingDown.Load() {
			select {
			case s.queue.eventsChan <- bc.payload:
				sent = true
			default:
			}
		}
		s.sendMu.RUnlock()
		if sent {
			return
		}

		select {
		case <-s.done:
			return
		case <-ticker.C:
		}
	}
}

func (s *subscriber) shutdown() {
	s.closeOnce.Do(func() {
		// Signal deliveries to stop and unblock retry loops, then take the
		// write lock so no in-flight send is touching the event channel when
		// it is closed.
		s.shuttingDown.Store(true)
		close(s.done)
		s.sendMu.Lock()
		s.queue.destroy()
		s.sendMu.Unlock()
	})
}

// inMemoryQueue implements Queue interface.
type inMemoryQueue struct {
	broker     *inMemoryEventBroker
	closedChan chan struct{}
	eventsChan chan *Message

	closeOnce sync.Once
	// closed mirrors closedChan for non-blocking checks.
	closed atomic.Bool
	// destroyed is set once the connection has been removed from the broker,
	// either by an explicit Close or by the broker shutting down. It prevents
	// the two paths from racing to close eventsChan twice.
	destroyed atomic.Bool
}

var _ Reader = (*inMemoryQueue)(nil)
var _ Writer = (*inMemoryQueue)(nil)

func (q *inMemoryQueue) isClosed() bool {
	return q.closed.Load()
}

func (q *inMemoryQueue) Write(ctx context.Context, message *Message) error {
	if q.isClosed() {
		return ErrQueueClosed
	}

	bc := &broadcast{sender: q, payload: message, dispatched: make(chan struct{})}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-q.closedChan:
		return ErrQueueClosed
	case q.broker.broadcastChan <- bc:
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-q.closedChan:
		return ErrQueueClosed
	case <-bc.dispatched:
		if bc.aborted.Load() {
			return ErrQueueClosed
		}
	}
	return nil
}

func (q *inMemoryQueue) Read(ctx context.Context) (*Message, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case message, ok := <-q.eventsChan: // allow to drain buffered events
		if !ok {
			return nil, ErrQueueClosed
		}
		return message, nil
	}
}

// Close unregisters the queue from the broker. It marks the connection closed
// first so blocked Write and delivery calls unblock instead of stalling. The
// unregistration request is dropped if the broker has already been destroyed.
// Queued but unconsumed events are discarded once the broker shuts the
// connection down.
func (q *inMemoryQueue) Close() error {
	q.markClosed()
	select {
	case q.broker.unregisterChan <- q:
	case <-q.broker.destroyed:
	}
	return nil
}

// markClosed closes closedChan exactly once and sets the closed flag.
func (q *inMemoryQueue) markClosed() {
	q.closeOnce.Do(func() {
		q.closed.Store(true)
		close(q.closedChan)
	})
}

// destroy closes the event channel. It is safe to call after Close and after
// broker shutdown.
func (q *inMemoryQueue) destroy() {
	if !q.destroyed.CompareAndSwap(false, true) {
		return
	}
	close(q.eventsChan)
	q.markClosed()
}
