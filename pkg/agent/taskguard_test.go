package agent

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/autobrr/distribrr/pkg/task"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var assertError = errors.New("boom")

func TestTaskGuard_firstRunsDuplicateIsIdempotent(t *testing.T) {
	var g taskGuard
	tk := task.Task{ID: uuid.New()}

	finish, err := g.acquire(tk)
	require.NoError(t, err)
	require.NotNil(t, finish, "the first request runs the task")

	// while it runs, another request must be refused as in-flight
	dupFinish, dupErr := g.acquire(tk)
	require.ErrorIs(t, dupErr, ErrTaskInFlight)
	assert.Nil(t, dupFinish)

	// still in flight: another duplicate gets the same answer
	dupFinish, dupErr = g.acquire(tk)
	require.ErrorIs(t, dupErr, ErrTaskInFlight)
	assert.Nil(t, dupFinish)

	finish(nil)

	// after success, duplicates no longer run anything
	finish2, err := g.acquire(tk)
	require.NoError(t, err)
	assert.Nil(t, finish2, "an already accepted task is answered without work")
}

func TestTaskGuard_failureCanBeRetried(t *testing.T) {
	var g taskGuard
	tk := task.Task{ID: uuid.New()}

	finish, err := g.acquire(tk)
	require.NoError(t, err)
	finish(assertError)

	// nothing was remembered, so the next request owns a fresh attempt
	finish, err = g.acquire(tk)
	require.NoError(t, err)
	assert.NotNil(t, finish)
	finish(nil)

	// now it is remembered
	finish, err = g.acquire(tk)
	require.NoError(t, err)
	assert.Nil(t, finish)
}

func TestTaskGuard_tasksWithoutIDAreNeverDeduplicated(t *testing.T) {
	var g taskGuard
	tk := task.Task{} // zero UUID

	finish, err := g.acquire(tk)
	require.NoError(t, err)
	assert.NotNil(t, finish)
	finish(nil)

	finish, err = g.acquire(tk)
	require.NoError(t, err)
	assert.NotNil(t, finish, "tasks without an id always run")
}

func TestTaskGuard_differentIDsAreIndependent(t *testing.T) {
	var g taskGuard

	finishA, err := g.acquire(task.Task{ID: uuid.New()})
	require.NoError(t, err)
	require.NotNil(t, finishA)

	finishB, err := g.acquire(task.Task{ID: uuid.New()})
	require.NoError(t, err)
	assert.NotNil(t, finishB)

	finishA(nil)
	finishB(nil)

	// distinct success entries
	finish, err := g.acquire(task.Task{ID: uuid.New()})
	require.NoError(t, err)
	assert.NotNil(t, finish)
}

func TestTaskGuard_evictsOldest(t *testing.T) {
	g := taskGuard{limit: 2}
	first, second, third := uuid.New(), uuid.New(), uuid.New()

	f, _ := g.acquire(task.Task{ID: first})
	f(nil)
	f, _ = g.acquire(task.Task{ID: second})
	f(nil)
	f, _ = g.acquire(task.Task{ID: third})
	f(nil)

	// first was evicted and runs again; the others stay idempotent
	f, err := g.acquire(task.Task{ID: first})
	require.NoError(t, err)
	assert.NotNil(t, f)

	f, err = g.acquire(task.Task{ID: second})
	require.NoError(t, err)
	assert.Nil(t, f)
}

// Many concurrent requests for one task: exactly one runs it and the rest are
// refused immediately while it is in flight; afterwards duplicates see it
// completed.
func TestTaskGuard_concurrentRequests(t *testing.T) {
	var g taskGuard
	tk := task.Task{ID: uuid.New()}

	release := make(chan struct{})
	var started, refused atomic.Int32

	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			finish, err := g.acquire(tk)
			if errors.Is(err, ErrTaskInFlight) {
				refused.Add(1)
				return
			}
			require.NoError(t, err)
			if finish == nil {
				return // another request already completed it
			}

			started.Add(1)
			<-release
			finish(nil)
		})
	}

	// the single owner reaches the gate; the other 15 hit the active entry
	deadline := time.Now().Add(time.Second)
	for (started.Load() != 1 || refused.Load() != 15) && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	require.Equal(t, int32(1), started.Load())
	require.Equal(t, int32(15), refused.Load())
	close(release)
	wg.Wait()

	// everything afterwards is an idempotent no-op
	finish, err := g.acquire(tk)
	require.NoError(t, err)
	assert.Nil(t, finish)
}
