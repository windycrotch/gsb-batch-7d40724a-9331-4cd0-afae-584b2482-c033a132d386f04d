package node

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/autobrr/distribrr/pkg/stats"
	"github.com/autobrr/distribrr/pkg/task"

	"github.com/c9s/goprocinfo/linux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNode_SetHealth_keepsRemoved(t *testing.T) {
	n := NewNode("node1", "http://127.0.0.1:0", "token", "worker")

	n.SetHealth(StatusReady)
	assert.Equal(t, Status(StatusReady), n.Status())

	n.SetStatus(StatusRemoved)

	// a health check that started before the deregister must not revive it
	n.SetHealth(StatusReady)
	assert.Equal(t, Status(StatusRemoved), n.Status())

	n.SetHealth(StatusUnknown)
	assert.Equal(t, Status(StatusRemoved), n.Status())
}

// The exact interleaving: a health check starts while the node is READY, the
// node is deregistered (REMOVED) while the check's HTTP call is still in
// flight, and only then does the check succeed. Its SetHealth must not bring
// the node back to READY.
func TestNode_healthCheckFinishingAfterDeregisterDoesNotRevive(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})

	agentSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/healthz/readiness" {
			close(entered)
			<-release
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer agentSrv.Close()

	n := NewNode("node1", agentSrv.URL, "token", "worker")
	n.SetStatus(StatusReady)

	// start the health check, like HealthChecks does each round
	checkDone := make(chan error, 1)
	go func() { checkDone <- n.HealthCheck(t.Context()) }()

	<-entered

	// deregister lands while the check is still waiting
	n.SetStatus(StatusRemoved)
	require.Equal(t, Status(StatusRemoved), n.Status())

	// the check now completes successfully
	close(release)
	select {
	case err := <-checkDone:
		require.NoError(t, err)
	case <-t.Context().Done():
		t.Fatal("health check did not finish")
	}

	// the successful-but-stale result must not revive the node
	n.SetHealth(StatusReady)
	assert.Equal(t, Status(StatusRemoved), n.Status())
}

// A failed health check that lands while the node is REMOVED likewise leaves
// it REMOVED (it must not flip to UNKNOWN either).
func TestNode_failedHealthCheckKeepsRemoved(t *testing.T) {
	n := NewNode("node1", "http://127.0.0.1:0", "token", "worker")
	n.SetStatus(StatusRemoved)

	n.SetHealth(StatusUnknown)
	n.SetHealth(StatusReady)

	assert.Equal(t, Status(StatusRemoved), n.Status())
}

func TestNode_MarshalJSON(t *testing.T) {
	n := NewNode("node1", "http://agent:7430", "secret", "worker")
	n.SetStatus(StatusReady)
	n.SetLabels(map[string]string{"region": "eu"})

	data, err := json.Marshal(n)
	require.NoError(t, err)

	var got map[string]any
	require.NoError(t, json.Unmarshal(data, &got))

	assert.Equal(t, "node1", got["name"])
	assert.Equal(t, "http://agent:7430", got["addr"])
	assert.Equal(t, "READY", got["status"])
	assert.Equal(t, map[string]any{"region": "eu"}, got["labels"])
	assert.NotContains(t, string(data), "secret")
}

func TestNode_concurrent(t *testing.T) {
	agentSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(stats.Stats{
			MemStats:    &linux.MemInfo{},
			DiskStats:   &linux.Disk{},
			ClientStats: map[string]stats.ClientStats{"qbit": {Name: "qbit"}},
		})
	}))
	defer agentSrv.Close()

	n := NewNode("node1", agentSrv.URL, "token", "worker")

	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for range 50 {
				n.Update(agentSrv.URL, "token", map[string]string{"region": "eu"})
				n.SetHealth(StatusReady)
			}
		})
		wg.Go(func() {
			for range 50 {
				_, _ = n.GetStats(t.Context())
				_ = n.HealthCheck(t.Context())
			}
		})
		wg.Go(func() {
			for range 50 {
				_ = n.Status()
				_ = n.Addr()
				_ = n.Labels()
				_ = n.Stats().ClientStats
				_, _ = json.Marshal(n)
			}
		})
	}
	wg.Wait()
}

func TestNode_GetLabels_cachesFetchedLabels(t *testing.T) {
	var fetches atomic.Int32
	agentSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetches.Add(1)
		json.NewEncoder(w).Encode(map[string]string{"region": "eu"})
	}))
	defer agentSrv.Close()

	n := NewNode("node1", agentSrv.URL, "token", "worker")

	for range 3 {
		labels, err := n.GetLabels(t.Context())
		require.NoError(t, err)
		assert.Equal(t, map[string]string{"region": "eu"}, labels)
	}

	assert.Equal(t, int32(1), fetches.Load())
}

// A task selected before a deregister must not be delivered: the node bumps
// its epoch when it enters REMOVED and StartTask refuses the stale view.
func TestNode_StartTask_rejectedAfterDeregister(t *testing.T) {
	var deliveries atomic.Int32
	agentSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/tasks" && r.Method == http.MethodPost {
			deliveries.Add(1)
			w.WriteHeader(http.StatusCreated)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer agentSrv.Close()

	n := NewNode("node1", agentSrv.URL, "token", "worker")
	n.SetStatus(StatusReady)

	// the server's view at selection time
	epoch := n.Epoch()

	// deregister lands while the task is in flight to the scheduler
	n.SetStatus(StatusRemoved)

	err := n.StartTask(t.Context(), epoch, &task.Event{})
	require.ErrorIs(t, err, ErrNodeNotCurrent)
	assert.Equal(t, int32(0), deliveries.Load(), "the removed node must not receive the task")
	assert.Equal(t, Status(StatusRemoved), n.Status())

	// health results landing afterwards never revive a REMOVED node
	n.SetHealth(StatusReady)
	assert.Equal(t, Status(StatusRemoved), n.Status())

	err = n.StartTask(t.Context(), n.Epoch(), &task.Event{})
	require.ErrorIs(t, err, ErrNodeNotCurrent)
	assert.Equal(t, int32(0), deliveries.Load())
}

// A node re-registering at another address (or with another token) must not
// get a task selected for its old address.
func TestNode_StartTask_rejectedAfterReregisterNewAddr(t *testing.T) {
	oldAgent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("the old agent must not be contacted after re-registration")
		w.WriteHeader(http.StatusNotFound)
	}))
	defer oldAgent.Close()

	var newDeliveries atomic.Int32
	newAgent := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/tasks" && r.Method == http.MethodPost {
			newDeliveries.Add(1)
			w.WriteHeader(http.StatusCreated)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer newAgent.Close()

	n := NewNode("node1", oldAgent.URL, "token", "worker")
	n.SetStatus(StatusReady)

	epoch := n.Epoch()

	// re-registration with a new address, like an agent restart on another port
	n.Update(newAgent.URL, "token", nil)
	n.SetStatus(StatusReady)

	require.ErrorIs(t, n.StartTask(t.Context(), epoch, &task.Event{}), ErrNodeNotCurrent)
	assert.Equal(t, int32(0), newDeliveries.Load(), "the new incarnation does not get the stale task")

	// the current view delivers to the new agent
	require.NoError(t, n.StartTask(t.Context(), n.Epoch(), &task.Event{}))
	assert.Equal(t, int32(1), newDeliveries.Load())
}

// An update that changes nothing about how to reach the agent must not bump
// the epoch, so an in-flight task is not needlessly rejected.
func TestNode_Epoch_stableOnNoopUpdate(t *testing.T) {
	agentSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer agentSrv.Close()

	n := NewNode("node1", agentSrv.URL, "token", "worker")
	n.SetStatus(StatusReady)

	epoch := n.Epoch()

	// same addr and token, only labels refreshed
	n.Update(agentSrv.URL, "token", map[string]string{"region": "eu"})
	assert.Equal(t, epoch, n.Epoch())

	require.NoError(t, n.StartTask(t.Context(), epoch, &task.Event{}))

	// a token change also invalidates the old view
	n.Update(agentSrv.URL, "other-token", map[string]string{"region": "eu"})
	assert.NotEqual(t, epoch, n.Epoch())
}

// A node revived by a re-registration after REMOVED takes tasks again under
// its new epoch, while the epoch captured while removed stays invalid.
func TestNode_StartTask_removedThenRevived(t *testing.T) {
	var deliveries atomic.Int32
	agentSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/tasks" && r.Method == http.MethodPost {
			deliveries.Add(1)
			w.WriteHeader(http.StatusCreated)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer agentSrv.Close()

	n := NewNode("node1", agentSrv.URL, "token", "worker")
	n.SetStatus(StatusReady)

	selected := n.Epoch()

	n.SetStatus(StatusRemoved)
	removedEpoch := n.Epoch()
	assert.NotEqual(t, selected, removedEpoch)

	// the agent registers again
	n.SetStatus(StatusReady)

	require.ErrorIs(t, n.StartTask(t.Context(), selected, &task.Event{}), ErrNodeNotCurrent)
	require.ErrorIs(t, n.StartTask(t.Context(), removedEpoch, &task.Event{}), ErrNodeNotCurrent)

	require.NoError(t, n.StartTask(t.Context(), n.Epoch(), &task.Event{}))
	assert.Equal(t, int32(1), deliveries.Load())
}
