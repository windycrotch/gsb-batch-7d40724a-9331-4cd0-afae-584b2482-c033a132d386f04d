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
	"reflect"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv/taskstore"
)

type eventVersionPair struct {
	event   a2a.Event
	version taskstore.TaskVersion
}

func newUnversioned(event a2a.Event) *eventVersionPair {
	return &eventVersionPair{event: event, version: taskstore.TaskVersionMissing}
}

func mustCreateReadWriter(t *testing.T, qm Manager, tid a2a.TaskID) (Reader, Writer) {
	t.Helper()
	r, err := qm.CreateReader(t.Context(), tid)
	if err != nil {
		t.Fatalf("qm.CreateReader() error = %v", err)
	}
	w, err := qm.CreateWriter(t.Context(), tid)
	if err != nil {
		t.Fatalf("qm.CreateWriter() error = %v", err)
	}
	return r, w
}

func mustWrite(t *testing.T, q Writer, messages ...*eventVersionPair) {
	t.Helper()
	for i, msg := range messages {
		if err := q.Write(t.Context(), &Message{Event: msg.event, TaskVersion: msg.version}); err != nil {
			t.Fatalf("q.Write() error = %v at %d", err, i)
		}
	}
}

func mustRead(t *testing.T, q Reader) (a2a.Event, taskstore.TaskVersion) {
	t.Helper()
	result, err := q.Read(t.Context())
	if err != nil {
		t.Fatalf("q.Read() error = %v", err)
	}
	return result.Event, result.TaskVersion
}

func newTestManager(t *testing.T, opts ...MemManagerOption) Manager {
	qm := NewInMemoryManager(opts...)
	t.Cleanup(func() {
		manager := qm.(*inMemoryManager)
		var ids []a2a.TaskID
		for tid := range manager.brokers {
			ids = append(ids, tid)
		}
		for _, tid := range ids {
			if err := qm.Destroy(t.Context(), tid); err != nil {
				t.Fatalf("qm.Destroy() error = %v", err)
			}
		}
	})
	return qm
}

func TestInMemoryQueue_WriteRead(t *testing.T) {
	t.Parallel()
	qm := newTestManager(t)

	tid := a2a.NewTaskID()
	readQueue, writeQueue := mustCreateReadWriter(t, qm, tid)

	want := &eventVersionPair{event: &a2a.Message{ID: "test-event"}, version: taskstore.TaskVersion(1)}
	mustWrite(t, writeQueue, want)
	got, gotVersion := mustRead(t, readQueue)
	if !reflect.DeepEqual(got, want.event) {
		t.Errorf("Read() got = %v, want %v", got, want)
	}
	if gotVersion != taskstore.TaskVersion(1) {
		t.Errorf("Read() got version = %v, want %v", gotVersion, taskstore.TaskVersion(1))
	}
}

func TestInMemoryQueue_DrainAfterDestroy(t *testing.T) {
	t.Parallel()
	qm := newTestManager(t)
	ctx, tid := t.Context(), a2a.NewTaskID()

	readQueue, writeQueue := mustCreateReadWriter(t, qm, tid)
	want := []*eventVersionPair{
		{event: &a2a.Message{ID: "test-event"}, version: taskstore.TaskVersion(1)},
		{event: &a2a.Message{ID: "test-event2"}, version: taskstore.TaskVersion(2)},
	}

	mustWrite(t, writeQueue, want...)

	if err := qm.Destroy(ctx, tid); err != nil {
		t.Fatalf("qm.Destroy() error = %v", err)
	}

	var got []*eventVersionPair
	for {
		msg, err := readQueue.Read(ctx)
		if errors.Is(err, ErrQueueClosed) {
			break
		}
		if err != nil {
			t.Fatalf("Read() error = %v", err)
		}
		got = append(got, &eventVersionPair{event: msg.Event, version: msg.TaskVersion})
	}
	if len(got) != len(want) {
		t.Fatalf("Read() got = %v, want %v", got, want)
	}
	for i, w := range want {
		if !reflect.DeepEqual(got[i].event, w.event) {
			t.Errorf("Read() got = %v, want %v", got, want)
		}
		if got[i].version != w.version {
			t.Errorf("Read() got version = %v, want %v", got[i].version, w.version)
		}
	}
}

func TestInMemoryQueue_ReadEmpty(t *testing.T) {
	t.Parallel()
	qm := newTestManager(t)
	tid := a2a.NewTaskID()

	readQueue, writeQueue := mustCreateReadWriter(t, qm, tid)
	completed := make(chan struct{})

	go func() {
		mustRead(t, readQueue)
		close(completed)
	}()

	select {
	case <-completed:
		t.Fatal("method should be blocking")
	case <-time.After(15 * time.Millisecond):
		// unblock blocked code by writing to queue
		mustWrite(t, writeQueue, newUnversioned(&a2a.Message{ID: "test"}))
	}
	<-completed
}

func TestInMemoryQueue_WriteFull(t *testing.T) {
	t.Parallel()
	qm := newTestManager(t, WithQueueBufferSize(1))
	tid := a2a.NewTaskID()

	readQueue, writeQueue := mustCreateReadWriter(t, qm, tid)
	completed := make(chan struct{})

	mustWrite(t, writeQueue, newUnversioned(&a2a.Message{ID: "1"}))
	go func() {
		mustWrite(t, writeQueue, newUnversioned(&a2a.Message{ID: "2"}))
		close(completed)
	}()

	select {
	case <-completed:
		t.Fatal("method should be blocking")
	case <-time.After(15 * time.Millisecond):
		// unblock blocked code by realising queue buffer
		mustRead(t, readQueue)
	}
	<-completed
}

func TestInMemoryQueue_WriteWithNoSubscribersDoesNotBlock(t *testing.T) {
	t.Parallel()
	qm := newTestManager(t, WithQueueBufferSize(0))
	tid := a2a.NewTaskID()

	writer, err := qm.CreateWriter(t.Context(), tid)
	if err != nil {
		t.Fatalf("qm.CreateWriter() error = %v", err)
	}
	mustWrite(t, writer, newUnversioned(&a2a.Message{ID: "test"}))
}

func TestInMemoryQueue_CloseUnsubscribesFromEvents(t *testing.T) {
	t.Parallel()
	qm := newTestManager(t, WithQueueBufferSize(0))
	ctx, tid := t.Context(), a2a.NewTaskID()

	readQueue, writeQueue := mustCreateReadWriter(t, qm, tid)

	if err := readQueue.Close(); err != nil {
		t.Fatalf("failed to close event queue: %v", err)
	}

	if err := writeQueue.Write(ctx, &Message{Event: &a2a.Message{ID: "test"}}); err != nil {
		t.Fatalf("Write() error = %v", err)
	}

	msg, err := readQueue.Read(ctx)
	if !errors.Is(err, ErrQueueClosed) {
		t.Fatalf("readQueue() = (%v, %v), want %v", msg, err, ErrQueueClosed)
	}
}

func TestInMemoryQueue_WriteWithCanceledContext(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())

	qm := newTestManager(t, WithQueueBufferSize(1))

	tid := a2a.NewTaskID()
	_, writeQueue := mustCreateReadWriter(t, qm, tid)

	// Fill the queue
	mustWrite(t, writeQueue, newUnversioned(&a2a.Message{ID: "1"}))
	cancel()

	err := writeQueue.Write(ctx, &Message{Event: &a2a.Message{ID: "2"}})
	if err == nil {
		t.Error("Write() with canceled context should have returned an error, but got nil")
	}
	if err != context.Canceled {
		t.Errorf("Write() error = %v, want %v", err, context.Canceled)
	}
}

func TestInMemoryQueue_BlockedWriteOnFullQueueThenDestroy(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	completed := make(chan struct{})

	qm := newTestManager(t, WithQueueBufferSize(1))

	tid := a2a.NewTaskID()
	_, writeQueue := mustCreateReadWriter(t, qm, tid)

	event := &a2a.Message{ID: "test"}

	// Fill the queue
	mustWrite(t, writeQueue, newUnversioned(&a2a.Message{ID: "1"}))

	go func() {
		err := writeQueue.Write(t.Context(), &Message{Event: event})
		if !errors.Is(err, ErrQueueClosed) {
			t.Errorf("Write() error = %v, want %v", err, ErrQueueClosed)
			return
		}
		close(completed)
	}()

	select {
	case <-completed:
		t.Fatal("method should be blocking")
	case <-time.After(20 * time.Millisecond):
		// unblock blocked code by closing queue
		err := qm.Destroy(ctx, tid)
		if err != nil {
			t.Fatalf("Close() error = %v", err)
		}
	}
	<-completed
}

// TestInMemoryQueue_BlockedWriteOnFullQueueThenSubscriberClose verifies that a
// Write blocked on a full subscriber buffer unblocks as soon as that
// subscriber closes its queue, instead of blocking forever and stalling
// subsequent broadcasts. The write itself succeeds: closing a different
// connection must not fail the sender's own connection.
func TestInMemoryQueue_BlockedWriteOnFullQueueThenSubscriberClose(t *testing.T) {
	t.Parallel()

	qm := newTestManager(t, WithQueueBufferSize(1))
	tid := a2a.NewTaskID()

	// A dedicated slow subscriber: its single-slot buffer is full and it
	// never reads.
	slowReader, writeQueue := mustCreateReadWriter(t, qm, tid)
	mustWrite(t, writeQueue, newUnversioned(&a2a.Message{ID: "first"}))

	completed := make(chan error, 1)
	go func() {
		completed <- writeQueue.Write(t.Context(), &Message{Event: &a2a.Message{ID: "blocked"}})
	}()

	select {
	case <-completed:
		t.Fatal("Write() should block while the subscriber buffer is full")
	case <-time.After(20 * time.Millisecond):
		if err := slowReader.Close(); err != nil {
			t.Fatalf("slowReader.Close() error = %v", err)
		}
	}

	select {
	case err := <-completed:
		if err != nil {
			t.Fatalf("Write() after subscriber Close() error = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Write() did not unblock after subscriber Close()")
	}
}

// TestInMemoryQueue_SlowSubscriberDoesNotBlockOtherSubscribers verifies that a
// subscriber with a full buffer which gets closed does not prevent broadcasts
// from reaching the remaining subscribers. Two dedicated readers are used so
// that no extra unconsumed connection participates in the broadcast fan-out.
func TestInMemoryQueue_SlowSubscriberDoesNotBlockOtherSubscribers(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	qm := newTestManager(t, WithQueueBufferSize(1))
	tid := a2a.NewTaskID()

	slowReader, err := qm.CreateReader(ctx, tid)
	if err != nil {
		t.Fatalf("CreateReader(slow) error = %v", err)
	}
	fastReader, err := qm.CreateReader(ctx, tid)
	if err != nil {
		t.Fatalf("CreateReader(fast) error = %v", err)
	}
	writeQueue, err := qm.CreateWriter(ctx, tid)
	if err != nil {
		t.Fatalf("CreateWriter() error = %v", err)
	}

	// Fill the slow subscriber's single-slot buffer; the fast one drains its copy.
	first := &a2a.Message{ID: "first"}
	mustWrite(t, writeQueue, newUnversioned(first))
	if got, _ := mustRead(t, fastReader); !reflect.DeepEqual(got, first) {
		t.Fatalf("fastReader got %v, want %v", got, first)
	}

	// The next broadcast cannot fit into the slow subscriber's full buffer.
	blockedWriteDone := make(chan struct{})
	second := &a2a.Message{ID: "second"}
	go func() {
		if err := writeQueue.Write(ctx, &Message{Event: second}); err != nil {
			t.Errorf("Write() error = %v, want nil", err)
		}
		close(blockedWriteDone)
	}()

	select {
	case <-blockedWriteDone:
		t.Fatal("Write() should block while the slow subscriber buffer is full")
	case <-time.After(20 * time.Millisecond):
	}

	// Closing the slow subscriber must unblock the broadcast, which then
	// reaches the fast subscriber.
	if err := slowReader.Close(); err != nil {
		t.Fatalf("slowReader.Close() error = %v", err)
	}

	select {
	case <-blockedWriteDone:
	case <-time.After(time.Second):
		t.Fatal("Write() stayed blocked after slow subscriber closed")
	}

	got, _ := mustRead(t, fastReader)
	if !reflect.DeepEqual(got, second) {
		t.Fatalf("fastReader got %v, want %v", got, second)
	}

	// A follow-up broadcast must not be affected by the abandoned subscriber.
	third := &a2a.Message{ID: "third"}
	mustWrite(t, writeQueue, newUnversioned(third))
	got, _ = mustRead(t, fastReader)
	if !reflect.DeepEqual(got, third) {
		t.Fatalf("fastReader got %v, want %v", got, third)
	}
}

// TestInMemoryQueue_ConnectAfterDestroyReturnsError verifies that once a
// broker is destroyed, new connections to that broker cannot be established.
// Note: the manager itself is allowed to create a fresh broker for a task ID
// after destroying the previous one, so the contract is tested at broker level.
func TestInMemoryQueue_ConnectAfterDestroyReturnsError(t *testing.T) {
	t.Parallel()

	broker := newInMemoryEventBroker(defaultQueueBufferSize)
	if _, err := broker.connect(); err != nil {
		t.Fatalf("connect() before destroy error = %v, want nil", err)
	}

	broker.destroy()

	if _, err := broker.connect(); err == nil {
		t.Fatal("connect() after broker destroy returned nil error, want error")
	}
}

// TestInMemoryQueue_CloseTwiceIsSafe verifies that closing a queue more than
// once does not panic and leaves Read failing with ErrQueueClosed.
func TestInMemoryQueue_CloseTwiceIsSafe(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	qm := newTestManager(t)
	tid := a2a.NewTaskID()

	reader, _ := mustCreateReadWriter(t, qm, tid)
	if err := reader.Close(); err != nil {
		t.Fatalf("first Close() error = %v", err)
	}
	if err := reader.Close(); err != nil {
		t.Fatalf("second Close() error = %v, want nil", err)
	}
	if _, err := reader.Read(ctx); !errors.Is(err, ErrQueueClosed) {
		t.Fatalf("Read() after Close() error = %v, want %v", err, ErrQueueClosed)
	}
}

// TestInMemoryQueue_CloseAfterDestroyDoesNotBlock verifies that closing a
// queue after its broker has been destroyed returns promptly instead of
// blocking on the broker's (now stopped) unregister channel.
func TestInMemoryQueue_CloseAfterDestroyDoesNotBlock(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	qm := newTestManager(t)
	tid := a2a.NewTaskID()

	reader, _ := mustCreateReadWriter(t, qm, tid)
	if err := qm.Destroy(ctx, tid); err != nil {
		t.Fatalf("Destroy() error = %v", err)
	}

	done := make(chan struct{})
	go func() {
		_ = reader.Close()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Close() blocked after broker destruction")
	}
}
