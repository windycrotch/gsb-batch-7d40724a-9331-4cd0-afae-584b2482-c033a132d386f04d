package agent

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/autobrr/distribrr/internal/testharness/fakeqbit"
	"github.com/autobrr/distribrr/internal/testharness/faketracker"
	"github.com/autobrr/distribrr/pkg/task"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newTaskService returns an agent with one qbit client in front of qbit and
// a short task timeout, ready to add torrents from the fake tracker.
func newTaskService(t *testing.T, qbit *fakeqbit.Server) *Service {
	t.Helper()

	cfg := NewConfig()
	cfg.Http.Token = "agent-test-token-0123"
	cfg.Clients["qbit"] = &QbitClient{
		Host: qbit.URL(),
		User: qbit.Username(),
		Pass: qbit.Password(),
		Rules: ClientRules{
			Torrents: TorrentRules{MaxActiveDownloads: 10},
		},
	}

	s := NewService(cfg)
	s.TaskTimeout = 5 * time.Second

	return s
}

func taskEvent(t *testing.T, tracker *faketracker.Tracker, name string) task.Task {
	t.Helper()

	u, _ := tracker.Add(name, 10_000_000)

	te := task.NewEvent()
	te.Task.ID = uuid.New()
	te.Task.Name = name
	te.Task.DownloadURL = u
	te.Task.Indexer = "fake"

	return te.Task
}

// A repeated task ID must not add the torrent to the same client twice; the
// duplicate answers success without fetching the .torrent again.
func TestService_StartTask_duplicateTaskIDAddedOnce(t *testing.T) {
	qbit := fakeqbit.New(t)
	tracker := faketracker.New(t)
	s := newTaskService(t, qbit)

	tk := taskEvent(t, tracker, "Dedup.Release-GRP")

	require.NoError(t, s.StartTask(t.Context(), tk))
	require.Len(t, qbit.Added(), 1)

	// the redelivered event is idempotent: no new fetch, no new add
	require.NoError(t, s.StartTask(t.Context(), tk))
	assert.Len(t, qbit.Added(), 1)
	assert.Equal(t, 1, tracker.Downloads("Dedup.Release-GRP"))
}

// Concurrent duplicates of one task: exactly one adds the torrent, the others
// are refused as in-flight instead of racing to add it.
func TestService_StartTask_concurrentDuplicates(t *testing.T) {
	qbit := fakeqbit.New(t)
	tracker := faketracker.New(t)
	s := newTaskService(t, qbit)

	tk := taskEvent(t, tracker, "Concurrent.Release-GRP")

	var wg sync.WaitGroup
	var ok, inFlight atomic.Int32

	for range 8 {
		wg.Go(func() {
			err := s.StartTask(t.Context(), tk)
			switch {
			case err == nil:
				ok.Add(1)
			case errors.Is(err, ErrTaskInFlight):
				inFlight.Add(1)
			default:
				t.Errorf("unexpected error: %v", err)
			}
		})
	}
	wg.Wait()

	// exactly one request owns the attempt; others either overlapped it
	// (ErrTaskInFlight) or landed after it succeeded (idempotent success)
	assert.Equal(t, int32(1), ok.Load(), "exactly one request runs the task")
	assert.Greater(t, inFlight.Load(), int32(0), "overlapping duplicates are refused")
	assert.Len(t, qbit.Added(), 1, "the torrent is added once")
	assert.Equal(t, 1, tracker.Downloads("Concurrent.Release-GRP"))

	// after it settles, another duplicate is an idempotent success
	require.NoError(t, s.StartTask(t.Context(), tk))
	assert.Len(t, qbit.Added(), 1)
}

// A task that failed is not remembered, so a retry of the same ID can still
// add it once the client recovers.
func TestService_StartTask_failureThenRetrySameID(t *testing.T) {
	qbit := fakeqbit.New(t)
	tracker := faketracker.New(t)
	s := newTaskService(t, qbit)

	tk := taskEvent(t, tracker, "Retry.Release-GRP")

	qbit.FailAdd(true)
	require.Error(t, s.StartTask(t.Context(), tk))
	assert.Empty(t, qbit.Added())

	qbit.FailAdd(false)
	require.NoError(t, s.StartTask(t.Context(), tk))
	require.Len(t, qbit.Added(), 1)

	// now it is remembered
	require.NoError(t, s.StartTask(t.Context(), tk))
	assert.Len(t, qbit.Added(), 1)
}

// After shutdown starts, new tasks are refused instead of queued, while an
// in-flight task is allowed to finish.
func TestService_StartTask_drainingRejectsAndFinishesInFlight(t *testing.T) {
	qbit := fakeqbit.New(t)

	entered := make(chan struct{})
	release := make(chan struct{})

	// a tracker that holds the .torrent fetch until the test releases it,
	// representing a task in flight when shutdown begins
	blockingTracker := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-release
		http.NotFound(w, r)
	}))
	t.Cleanup(blockingTracker.Close)

	cfg := NewConfig()
	cfg.Http.Token = "agent-test-token-0123"
	cfg.Clients["qbit"] = &QbitClient{Host: qbit.URL(), User: qbit.Username(), Pass: qbit.Password()}
	s := NewService(cfg)
	s.TaskTimeout = 10 * time.Second

	tk := task.NewEvent().Task
	tk.Name = "InFlight.Release-GRP"
	tk.DownloadURL = blockingTracker.URL + "/x.torrent"

	errCh := make(chan error, 1)
	go func() { errCh <- s.StartTask(context.Background(), tk) }()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("the in-flight task never reached the tracker")
	}

	// shutdown begins while the task is in flight
	s.draining.Store(true)

	// new tasks are rejected, not queued
	err := s.StartTask(t.Context(), task.NewEvent().Task)
	require.ErrorIs(t, err, ErrShuttingDown)
	assert.Empty(t, qbit.Added())

	// let the in-flight one finish (its fetch 404s, so it errors, but it ran)
	close(release)
	select {
	case <-errCh:
	case <-time.After(2 * time.Second):
		t.Fatal("the in-flight task did not finish")
	}
}

// The draining error maps to 503 on the HTTP API.
func TestAPIServer_tasks_rejectedWhileDraining(t *testing.T) {
	s := newRoomService(t, 500_000_000, 0, false)
	s.cfg.Http.Token = "agent-test-token-0123"
	s.draining.Store(true)

	te := task.NewEvent()
	body, err := json.Marshal(te)
	require.NoError(t, err)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/tasks/", bytes.NewReader(body))
	req.Header.Set("X-API-Token", "agent-test-token-0123")

	rec := httptest.NewRecorder()
	NewAPIServer(s.cfg, s).Handler().ServeHTTP(rec, req)

	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
	assert.Contains(t, rec.Body.String(), "shutting down")
}
