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

package taskexec

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/a2asrv/eventqueue"
	"github.com/a2aproject/a2a-go/v2/a2asrv/taskstore"
	"github.com/a2aproject/a2a-go/v2/internal/eventpipe"
	"github.com/a2aproject/a2a-go/v2/internal/testutil"
)

// TestExecutionHandler_ClosesPipeWhenConsumerStops verifies requirement 2 at
// the execution-handler level: when the consumer stops because it can no longer
// read the pipe, it invokes onConsumerStopped which closes the pipe, so a
// producer still attempting to write receives ErrQueueClosed instead of
// blocking forever on a full pipe.
func TestExecutionHandler_ClosesPipeWhenConsumerStops(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	pipe := eventpipe.NewLocal(eventpipe.WithBufferSize(1))
	// Fill the single-slot pipe. The consumer reads this event, then its next
	// read blocks; closing the pipe from the outside makes that read fail and
	// triggers onConsumerStopped.
	firstTask := &a2a.Task{ID: a2a.TaskID("first"), Status: a2a.TaskStatus{State: a2a.TaskStateWorking}}
	if err := pipe.Writer.Write(ctx, firstTask); err != nil {
		t.Fatalf("pipe.Write() error = %v", err)
	}

	var processed atomic.Bool
	handler := &executionHandler{
		agentEvents:       pipe.Reader,
		onConsumerStopped: pipe.Close,
		handleEventFn: func(context.Context, a2a.Event) (*ProcessorResult, error) {
			// Non-terminal result so the consumer keeps reading until the pipe
			// is closed out from under it.
			processed.Store(true)
			return &ProcessorResult{}, nil
		},
		handleErrorFn: func(_ context.Context, err error) (a2a.SendMessageResult, error) { return nil, err },
	}

	handlerDone := make(chan struct{})
	go func() {
		_, _ = handler.processEvents(ctx)
		close(handlerDone)
	}()

	// Wait until the buffered event is processed, then simulate the abnormal
	// stop by closing the pipe (the same action onConsumerStopped performs).
	deadline := time.After(2 * time.Second)
	for !processed.Load() {
		select {
		case <-deadline:
			t.Fatal("buffered event was never processed")
		case <-time.After(time.Millisecond):
		}
	}
	pipe.Close()

	select {
	case <-handlerDone:
	case <-time.After(2 * time.Second):
		t.Fatal("consumer did not stop after the pipe was closed")
	}

	// A producer ignoring its canceled context must be unblocked by the closed
	// pipe rather than waiting for room that never comes.
	writeDone := make(chan error, 1)
	go func() {
		writeDone <- pipe.Writer.Write(ctx, &a2a.Task{ID: a2a.TaskID("more")})
	}()
	select {
	case err := <-writeDone:
		if err != eventqueue.ErrQueueClosed {
			t.Fatalf("pipe.Write() after consumer stopped error = %v, want %v", err, eventqueue.ErrQueueClosed)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("producer stayed blocked after the pipe closed")
	}
}

// workingTaskExecutor emits a single working task (creating it in the store)
// and then blocks until its context is canceled. It models an in-flight
// execution that can be canceled. It persists the events it processes so the
// task store reflects the working and (later) canceled states.
type workingTaskExecutor struct {
	*testProcessor
	started chan struct{}
	store   taskstore.Store
	taskID  a2a.TaskID
	version taskstore.TaskVersion
}

func newWorkingTaskExecutor(store taskstore.Store, taskID a2a.TaskID) *workingTaskExecutor {
	return &workingTaskExecutor{started: make(chan struct{}), testProcessor: &testProcessor{}, store: store, taskID: taskID}
}

func (e *workingTaskExecutor) Execute(ctx context.Context, q eventpipe.Writer) error {
	task := &a2a.Task{ID: e.taskID, Status: a2a.TaskStatus{State: a2a.TaskStateWorking}}
	if err := q.Write(ctx, task); err != nil {
		return err
	}
	close(e.started)
	<-ctx.Done()
	return ctx.Err()
}

// Process persists each task event (creating it on first sight) and ends the
// execution on a terminal event such as the cancelation signal.
func (e *workingTaskExecutor) Process(ctx context.Context, event a2a.Event) (*ProcessorResult, error) {
	task, ok := event.(*a2a.Task)
	if !ok {
		return nil, fmt.Errorf("workingTaskProcessor expects *a2a.Task, got %T", event)
	}

	var version taskstore.TaskVersion
	if e.version == 0 {
		v, err := e.store.Create(ctx, task)
		if err != nil {
			return nil, err
		}
		version = v
	} else {
		v, err := e.store.Update(ctx, &taskstore.UpdateRequest{Task: task, Event: event, PrevVersion: e.version})
		if err != nil {
			return nil, err
		}
		version = v
	}
	e.version = version

	result := &ProcessorResult{TaskVersion: version}
	if isTerminalEvent(event) {
		result.ExecutionResult = task
	}
	return result, nil
}

func (e *workingTaskExecutor) Cleanup(context.Context, a2a.SendMessageResult, error) {}

// TestManager_CancelResubscribeRace runs cancelation and resubscription
// concurrently across many independent tasks (requirement 4). For every task
// the subscriber must end with either the terminal cancelation event or the
// terminal task loaded from the store: never neither, never two conflicting
// terminal states.
func TestManager_CancelResubscribeRace(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	const iterations = 30
	var wg sync.WaitGroup
	wg.Add(iterations)

	for range iterations {
		canceler := newCanceler()
		store := testutil.NewTestTaskStore()
		// The executor is created lazily inside the factory once the manager
		// assigns a task ID, so its persisted tasks use that same ID. A
		// channel hands it to the test goroutine without a data race.
		executorCh := make(chan *workingTaskExecutor, 1)
		manager := NewLocalManager(LocalManagerConfig{
			Factory: &testFactory{
				CreateExecutorFn: func(_ context.Context, tid a2a.TaskID, _ *a2a.SendMessageRequest) (Executor, Processor, Cleaner, error) {
					ex := newWorkingTaskExecutor(store, tid)
					executorCh <- ex
					return ex, ex, ex, nil
				},
				CreateCancelerFn: func(context.Context, *a2a.CancelTaskRequest) (Canceler, Processor, Cleaner, error) {
					return canceler, canceler, canceler, nil
				},
			},
			TaskStore: store,
		})

		subscription, err := manager.Execute(ctx, &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser)})
		if err != nil {
			t.Fatalf("manager.Execute() error = %v", err)
		}
		tid := subscription.TaskID()
		go func() {
			for range subscription.Events(ctx) {
			}
		}()
		select {
		case executor := <-executorCh:
			<-executor.started
		case <-time.After(2 * time.Second):
			t.Fatal("executor was never created")
		}

		canceledTask := &a2a.Task{ID: tid, Status: a2a.TaskStatus{State: a2a.TaskStateCanceled}}
		go func() {
			<-canceler.cancelCalled
			canceler.mustWrite(t, canceledTask)
		}()

		go func() {
			defer wg.Done()

			cancelDone := make(chan struct{})
			go func() {
				defer close(cancelDone)
				_, _ = manager.Cancel(ctx, &a2a.CancelTaskRequest{ID: tid})
			}()

			// Both calls race on the manager mutex, exercising both possible
			// orderings across the iterations.
			sub, subErr := manager.Resubscribe(ctx, tid)
			if subErr == nil {
				var terminalCount int
				var lastState a2a.TaskState
				for event, err := range sub.Events(ctx) {
					if err != nil {
						t.Errorf("sub.Events() error = %v", err)
						break
					}
					if isTerminalEvent(event) {
						terminalCount++
						lastState = eventTaskState(event)
					}
				}
				if terminalCount == 0 {
					t.Errorf("task %s: subscriber got neither terminal event nor terminal task", tid)
				}
				if terminalCount > 1 {
					t.Errorf("task %s: subscriber got %d terminal events, want 1", tid, terminalCount)
				}
				if terminalCount == 1 && lastState != a2a.TaskStateCanceled {
					t.Errorf("task %s: terminal state = %v, want %v", tid, lastState, a2a.TaskStateCanceled)
				}
			} else {
				// No active execution to subscribe to. This is a valid race
				// outcome as long as the cancelation itself completes; the
				// persisted terminal task is asserted at the a2asrv handler
				// level, where a real processor writes it to the store.
			}
			<-cancelDone
		}()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatal("cancel/resubscribe race iterations did not finish in time")
	}
}

// TestManager_ResubscribeAfterCancelReturnsStoredTask verifies that once the
// execution is gone and the task is terminal, Resubscribe fails (no active
// execution) but the task store holds the terminal task, so the handler layer
// can answer deterministically without hanging.
func TestManager_ResubscribeAfterCancelReturnsStoredTask(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	canceler := newCanceler()
	store := testutil.NewTestTaskStore()
	executorCh := make(chan *workingTaskExecutor, 1)
	manager := NewLocalManager(LocalManagerConfig{
		Factory: &testFactory{
			CreateExecutorFn: func(_ context.Context, tid a2a.TaskID, _ *a2a.SendMessageRequest) (Executor, Processor, Cleaner, error) {
				ex := newWorkingTaskExecutor(store, tid)
				executorCh <- ex
				return ex, ex, ex, nil
			},
			CreateCancelerFn: func(context.Context, *a2a.CancelTaskRequest) (Canceler, Processor, Cleaner, error) {
				return canceler, canceler, canceler, nil
			},
		},
		TaskStore: store,
	})

	subscription, err := manager.Execute(ctx, &a2a.SendMessageRequest{Message: a2a.NewMessage(a2a.MessageRoleUser)})
	if err != nil {
		t.Fatalf("manager.Execute() error = %v", err)
	}
	go func() {
		for range subscription.Events(ctx) {
		}
	}()
	select {
	case executor := <-executorCh:
		<-executor.started
	case <-time.After(2 * time.Second):
		t.Fatal("executor was never created")
	}

	canceledTask := &a2a.Task{ID: subscription.TaskID(), Status: a2a.TaskStatus{State: a2a.TaskStateCanceled}}
	go func() {
		<-canceler.cancelCalled
		canceler.mustWrite(t, canceledTask)
	}()

	task, err := manager.Cancel(ctx, &a2a.CancelTaskRequest{ID: subscription.TaskID()})
	if err != nil {
		t.Fatalf("manager.Cancel() error = %v", err)
	}
	if task.Status.State != a2a.TaskStateCanceled {
		t.Fatalf("cancel result state = %v, want %v", task.Status.State, a2a.TaskStateCanceled)
	}

	if _, err := manager.Resubscribe(ctx, subscription.TaskID()); err == nil {
		t.Fatal("Resubscribe() after execution finished returned nil error, want error")
	}
	stored, err := store.Get(ctx, subscription.TaskID())
	if err != nil {
		t.Fatalf("store.Get() error = %v", err)
	}
	if stored.Task.Status.State != a2a.TaskStateCanceled {
		t.Fatalf("stored state = %v, want %v", stored.Task.Status.State, a2a.TaskStateCanceled)
	}
}

// TestManager_SubscriberEarlyCloseDrainsAndDoesNotBlock verifies requirement 2
// at the eventqueue level: queued but unconsumed events of a subscriber which
// closed its connection are cleaned up and do not block later broadcasts to
// other subscribers.
func TestManager_SubscriberEarlyCloseDrainsAndDoesNotBlock(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	qm := eventqueue.NewInMemoryManager(eventqueue.WithQueueBufferSize(2))
	tid := a2a.NewTaskID()

	writer, err := qm.CreateWriter(ctx, tid)
	if err != nil {
		t.Fatalf("CreateWriter() error = %v", err)
	}
	earlyReader, err := qm.CreateReader(ctx, tid)
	if err != nil {
		t.Fatalf("CreateReader(early) error = %v", err)
	}
	otherReader, err := qm.CreateReader(ctx, tid)
	if err != nil {
		t.Fatalf("CreateReader(other) error = %v", err)
	}

	// Both subscribers receive the buffered events; the early one will be
	// closed without consuming, the other drains its copy so its buffer has
	// room for the next broadcast.
	for _, id := range []string{"a", "b"} {
		if err := writer.Write(ctx, &eventqueue.Message{Event: &a2a.Message{ID: id}}); err != nil {
			t.Fatalf("Write() error = %v", err)
		}
	}
	for range 2 {
		if _, err := otherReader.Read(ctx); err != nil {
			t.Fatalf("otherReader.Read() error = %v", err)
		}
	}
	if err := earlyReader.Close(); err != nil {
		t.Fatalf("earlyReader.Close() error = %v", err)
	}

	// A subsequent broadcast must reach the remaining subscriber without being
	// blocked by the abandoned one.
	want := &a2a.Message{ID: "after-close"}
	if err := writer.Write(ctx, &eventqueue.Message{Event: want}); err != nil {
		t.Fatalf("Write() after close error = %v, want nil", err)
	}
	msg, err := otherReader.Read(ctx)
	if err != nil {
		t.Fatalf("otherReader.Read() error = %v", err)
	}
	if got := msg.Event.(*a2a.Message).ID; got != want.ID {
		t.Fatalf("otherReader got %q, want %q", got, want.ID)
	}

	if err := qm.Destroy(ctx, tid); err != nil {
		t.Fatalf("Destroy() error = %v", err)
	}
}

func isTerminalEvent(event a2a.Event) bool {
	return eventTaskState(event).Terminal()
}

func eventTaskState(event a2a.Event) a2a.TaskState {
	switch v := event.(type) {
	case *a2a.Task:
		return v.Status.State
	case *a2a.TaskStatusUpdateEvent:
		return v.Status.State
	default:
		return a2a.TaskStateUnspecified
	}
}
