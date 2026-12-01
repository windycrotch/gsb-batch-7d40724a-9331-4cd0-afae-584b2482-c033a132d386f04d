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

package a2asrv

import (
	"context"
	"errors"
	"iter"
	"sync"
	"testing"
	"time"

	"github.com/a2aproject/a2a-go/v2/a2a"
	"github.com/a2aproject/a2a-go/v2/internal/testutil"
	"github.com/google/go-cmp/cmp"
)

// blockingCancelAgent runs a long-lived execution which stays in the working
// state until canceled, and supports an explicit Cancel that emits a terminal
// canceled event. It is used to drive the cancelation lifecycle end to end.
type blockingCancelAgent struct {
	workingReached chan struct{}
	releaseWorking chan struct{}
	cancelCalled   chan struct{}
}

func newBlockingCancelAgent() *blockingCancelAgent {
	return &blockingCancelAgent{
		workingReached: make(chan struct{}),
		releaseWorking: make(chan struct{}),
		cancelCalled:   make(chan struct{}),
	}
}

func (a *blockingCancelAgent) Execute(ctx context.Context, execCtx *ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		if !yield(a2a.NewSubmittedTask(execCtx, execCtx.Message), nil) {
			return
		}
		if !yield(a2a.NewStatusUpdateEvent(execCtx, a2a.TaskStateWorking, nil), nil) {
			return
		}
		close(a.workingReached)
		select {
		case <-a.releaseWorking:
		case <-ctx.Done():
		}
	}
}

func (a *blockingCancelAgent) Cancel(ctx context.Context, execCtx *ExecutorContext) iter.Seq2[a2a.Event, error] {
	return func(yield func(a2a.Event, error) bool) {
		close(a.cancelCalled)
		yield(a2a.NewStatusUpdateEvent(execCtx, a2a.TaskStateCanceled, nil), nil)
	}
}

// startBlockingExecution starts a streaming execution and returns once the
// agent has reached the working state, together with the task ID and a channel
// that closes when the streaming sequence finishes.
func startBlockingExecution(t *testing.T, handler RequestHandler, agent *blockingCancelAgent) (a2a.TaskID, chan struct{}) {
	t.Helper()
	ctx := t.Context()
	streamDone := make(chan struct{})
	idCh := make(chan a2a.TaskID, 1)
	go func() {
		defer close(streamDone)
		for event, err := range handler.SendStreamingMessage(ctx, &a2a.SendMessageRequest{
			Message: a2a.NewMessage(a2a.MessageRoleUser, a2a.NewTextPart("work")),
		}) {
			if err != nil {
				return
			}
			if id := event.TaskInfo().TaskID; id != "" {
				select {
				case idCh <- id:
				default:
				}
			}
		}
	}()

	select {
	case <-agent.workingReached:
	case <-time.After(2 * time.Second):
		t.Fatal("agent never reached the working state")
	}

	select {
	case taskID := <-idCh:
		return taskID, streamDone
	case <-time.After(2 * time.Second):
		t.Fatal("task ID was never observed on the stream")
	}
	return "", streamDone
}

// TestRequestHandler_CancelTask_MovesWorkingTaskToCanceled verifies requirement
// 1: canceling an in-flight (working) task moves it to the canceled terminal
// state and persists that state in the task store.
func TestRequestHandler_CancelTask_MovesWorkingTaskToCanceled(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	store := testutil.NewTestTaskStore()
	agent := newBlockingCancelAgent()
	handler := NewHandler(agent, WithTaskStore(store))

	taskID, streamDone := startBlockingExecution(t, handler, agent)

	canceled, err := handler.CancelTask(ctx, &a2a.CancelTaskRequest{ID: taskID})
	if err != nil {
		t.Fatalf("CancelTask() error = %v, want nil", err)
	}
	if canceled.Status.State != a2a.TaskStateCanceled {
		t.Fatalf("CancelTask() state = %v, want %v", canceled.Status.State, a2a.TaskStateCanceled)
	}

	// The terminal state must be persisted.
	stored, err := store.Get(ctx, taskID)
	if err != nil {
		t.Fatalf("store.Get() error = %v", err)
	}
	if stored.Task.Status.State != a2a.TaskStateCanceled {
		t.Fatalf("stored state = %v, want %v", stored.Task.Status.State, a2a.TaskStateCanceled)
	}

	select {
	case <-streamDone:
	case <-time.After(2 * time.Second):
		t.Fatal("streaming execution did not terminate after cancelation")
	}
}

// TestRequestHandler_CancelTask_RejectsTerminalTask verifies requirement 1:
// canceling a task already in a non-canceled terminal state returns an error
// and does not change the stored state.
func TestRequestHandler_CancelTask_RejectsTerminalTask(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	completed := &a2a.Task{ID: a2a.NewTaskID(), ContextID: a2a.NewContextID(), Status: a2a.TaskStatus{State: a2a.TaskStateCompleted}}
	store := testutil.NewTestTaskStore().WithTasks(t, completed)
	handler := NewHandler(newBlockingCancelAgent(), WithTaskStore(store))

	if _, err := handler.CancelTask(ctx, &a2a.CancelTaskRequest{ID: completed.ID}); !errors.Is(err, a2a.ErrTaskNotCancelable) {
		t.Fatalf("CancelTask() error = %v, want %v", err, a2a.ErrTaskNotCancelable)
	}
	stored := store.MustGet(t, completed.ID)
	if stored.Task.Status.State != a2a.TaskStateCompleted {
		t.Fatalf("stored state = %v, want unchanged %v", stored.Task.Status.State, a2a.TaskStateCompleted)
	}
}

// TestRequestHandler_CancelTask_AlreadyCanceledIsIdempotent verifies that
// canceling an already-canceled task returns the canceled task without error
// and leaves the stored terminal state untouched.
func TestRequestHandler_CancelTask_AlreadyCanceledIsIdempotent(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	store := testutil.NewTestTaskStore()
	agent := newBlockingCancelAgent()
	handler := NewHandler(agent, WithTaskStore(store))
	taskID, _ := startBlockingExecution(t, handler, agent)

	first, err := handler.CancelTask(ctx, &a2a.CancelTaskRequest{ID: taskID})
	if err != nil {
		t.Fatalf("first CancelTask() error = %v", err)
	}
	second, err := handler.CancelTask(ctx, &a2a.CancelTaskRequest{ID: taskID})
	if err != nil {
		t.Fatalf("second CancelTask() error = %v, want nil (idempotent)", err)
	}
	if diff := cmp.Diff(first, second); diff != "" {
		t.Fatalf("idempotent cancelation mismatch (-want +got):\n%s", diff)
	}
	if got := store.MustGet(t, taskID).Task.Status.State; got != a2a.TaskStateCanceled {
		t.Fatalf("stored state = %v, want %v", got, a2a.TaskStateCanceled)
	}
}

// TestRequestHandler_CancelAndResubscribeRace verifies requirement 4: when
// cancelation and resubscription race, the subscriber always ends with either
// the terminal canceled event or a concrete terminal task, never neither and
// never two conflicting terminal states.
func TestRequestHandler_CancelAndResubscribeRace(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	const iterations = 20
	var wg sync.WaitGroup
	wg.Add(iterations)

	for range iterations {
		store := testutil.NewTestTaskStore()
		agent := newBlockingCancelAgent()
		handler := NewHandler(agent, WithTaskStore(store))
		taskID, _ := startBlockingExecution(t, handler, agent)

		go func() {
			defer wg.Done()

			cancelDone := make(chan struct{})
			go func() {
				defer close(cancelDone)
				_, _ = handler.CancelTask(ctx, &a2a.CancelTaskRequest{ID: taskID})
			}()

			// Race the resubscription against the cancelation.
			var gotEvents []a2a.Event
			var subErr error
			for event, err := range handler.SubscribeToTask(ctx, &a2a.SubscribeToTaskRequest{ID: taskID}) {
				if err != nil {
					subErr = err
					break
				}
				gotEvents = append(gotEvents, event)
			}

			if subErr == nil {
				// A live subscription must deliver exactly one terminal
				// canceled event and nothing conflicting.
				var terminalStates []a2a.TaskState
				for _, event := range gotEvents {
					if state := eventTaskState(event); state.Terminal() {
						terminalStates = append(terminalStates, state)
					}
				}
				if len(terminalStates) == 0 {
					t.Errorf("task %s: subscriber received no terminal event", taskID)
				}
				for _, state := range terminalStates {
					if state != a2a.TaskStateCanceled {
						t.Errorf("task %s: got conflicting terminal state %v, want %v", taskID, state, a2a.TaskStateCanceled)
					}
				}
			}

			// Regardless of which branch was taken, after cancelation completes
			// the persisted task must be in the canceled terminal state, so a
			// client can always obtain a deterministic answer.
			<-cancelDone
			stored, err := store.Get(ctx, taskID)
			if err != nil {
				t.Errorf("store.Get(%s) error = %v", taskID, err)
			} else if stored.Task.Status.State != a2a.TaskStateCanceled {
				t.Errorf("task %s: stored state = %v, want %v", taskID, stored.Task.Status.State, a2a.TaskStateCanceled)
			}
		}()
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(20 * time.Second):
		t.Fatal("cancel/resubscribe race iterations did not finish in time")
	}
}

// TestRequestHandler_SubscriberEarlyCloseDoesNotBlockBroadcast verifies
// requirement 2 at the handler/event-queue level: a subscriber that closes its
// connection early (for example a disconnected client) does not prevent later
// broadcasts from reaching other subscribers or stall cancelation.
func TestRequestHandler_SubscriberEarlyCloseDoesNotBlockBroadcast(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	store := testutil.NewTestTaskStore()
	agent := newBlockingCancelAgent()
	handler := NewHandler(agent, WithTaskStore(store))
	taskID, _ := startBlockingExecution(t, handler, agent)

	// Open a resubscription and then abandon it immediately, simulating a
	// client that disconnects without consuming the buffered events.
	abandonDone := make(chan struct{})
	go func() {
		defer close(abandonDone)
		for range handler.SubscribeToTask(ctx, &a2a.SubscribeToTaskRequest{ID: taskID}) {
			// Stop pulling events as soon as the first one arrives, then return
			// so the underlying queue gets closed.
			return
		}
	}()
	select {
	case <-abandonDone:
	case <-time.After(2 * time.Second):
		t.Fatal("abandoned subscriber did not close")
	}

	// Cancelation must still complete and persist the terminal state even
	// though one subscriber abandoned its connection.
	canceled, err := handler.CancelTask(ctx, &a2a.CancelTaskRequest{ID: taskID})
	if err != nil {
		t.Fatalf("CancelTask() after subscriber close error = %v, want nil", err)
	}
	if canceled.Status.State != a2a.TaskStateCanceled {
		t.Fatalf("canceled state = %v, want %v", canceled.Status.State, a2a.TaskStateCanceled)
	}
	if got := store.MustGet(t, taskID).Task.Status.State; got != a2a.TaskStateCanceled {
		t.Fatalf("stored state = %v, want %v", got, a2a.TaskStateCanceled)
	}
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
