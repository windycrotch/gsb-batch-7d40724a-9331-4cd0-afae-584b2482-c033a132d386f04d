package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/autobrr/distribrr/pkg/node"
	"github.com/autobrr/distribrr/pkg/stats"
	"github.com/autobrr/distribrr/pkg/task"

	"github.com/c9s/goprocinfo/linux"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeDispatchAgent is an in-process agent for SendWork tests: it serves
// verify/labels/stats like a real one and counts POST /api/v1/tasks.
type fakeDispatchAgent struct {
	*httptest.Server

	mu        sync.Mutex
	tasks     int
	taskError int // status code a task request answers, 0 means 201
}

func newFakeDispatchAgent(t *testing.T) *fakeDispatchAgent {
	t.Helper()

	f := &fakeDispatchAgent{}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/verify":
			w.WriteHeader(http.StatusOK)
		case "/api/v1/labels":
			json.NewEncoder(w).Encode(map[string]string{})
		case "/api/v1/stats":
			json.NewEncoder(w).Encode(stats.Stats{
				MemStats:    &linux.MemInfo{},
				DiskStats:   &linux.Disk{},
				ClientStats: map[string]stats.ClientStats{"qbit": {Name: "qbit", Status: stats.ClientStatusReady}},
			})
		case "/api/v1/tasks":
			f.mu.Lock()
			f.tasks++
			status := f.taskError
			f.mu.Unlock()

			if status != 0 {
				w.WriteHeader(status)
				_, _ = w.Write([]byte(`{"error":"agent said no"}`))
				return
			}
			w.WriteHeader(http.StatusCreated)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(f.Close)

	return f
}

func (f *fakeDispatchAgent) taskCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.tasks
}

func (f *fakeDispatchAgent) failTasks(status int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.taskError = status
}

// newDispatchService starts a service with one registered READY node in front
// of agentSrv.
func newDispatchService(t *testing.T, agentSrv *fakeDispatchAgent) (*Service, *node.Node) {
	t.Helper()

	s := newTestService(t, filepath.Join(t.TempDir(), "config.yaml"))
	require.NoError(t, s.OnRegister(t.Context(), registerRequest("node1", agentSrv.URL, "agent-token")))

	nodes := s.GetNodes()
	require.Len(t, nodes, 1)

	return s, nodes[0]
}

func newTaskEvent() task.Event {
	te := task.NewEvent()
	te.Task.ID = uuid.New()
	te.Task.Name = "Dispatch.Release-GRP"
	return te
}

// A redelivered webhook must not add the same task to the same node twice.
func TestService_SendWork_redeliveredTaskDeliveredOnce(t *testing.T) {
	agentSrv := newFakeDispatchAgent(t)
	s, _ := newDispatchService(t, agentSrv)

	te := newTaskEvent()

	require.NoError(t, s.SendWork(t.Context(), te))
	require.NoError(t, s.SendWork(t.Context(), te))
	require.NoError(t, s.SendWork(t.Context(), te))

	assert.Equal(t, 1, agentSrv.taskCount(), "the node must accept the task at most once")
}

// Two replicas of one task event are different deliveries, while a redelivery
// of the same event must not reach either node again.
func TestService_SendWork_redeliveryAcrossReplicas(t *testing.T) {
	first, second := newFakeDispatchAgent(t), newFakeDispatchAgent(t)

	s := newTestService(t, filepath.Join(t.TempDir(), "config.yaml"))
	require.NoError(t, s.OnRegister(t.Context(), registerRequest("node1", first.URL, "agent-token")))
	require.NoError(t, s.OnRegister(t.Context(), registerRequest("node2", second.URL, "agent-token")))

	te := newTaskEvent()
	te.Task.MaxAllowedReplicas = 2

	require.NoError(t, s.SendWork(t.Context(), te))
	assert.Equal(t, 1, first.taskCount())
	assert.Equal(t, 1, second.taskCount())

	// redelivery: both nodes already accepted it, nothing is sent again, but
	// the webhook still succeeds
	require.NoError(t, s.SendWork(t.Context(), te))
	assert.Equal(t, 1, first.taskCount())
	assert.Equal(t, 1, second.taskCount())
}

// A failed delivery is not remembered: the next attempt may try the node
// again, and an all-failed webhook returns a non-2xx error naming the reason.
func TestService_SendWork_allFailedExplainsReasons(t *testing.T) {
	agentSrv := newFakeDispatchAgent(t)
	s, _ := newDispatchService(t, agentSrv)

	agentSrv.failTasks(http.StatusServiceUnavailable)

	err := s.SendWork(t.Context(), newTaskEvent())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to send task to any node")
	assert.Contains(t, err.Error(), "node1")
	assert.Contains(t, err.Error(), "agent said no")

	// the failed claim was released, so after recovery the task goes through
	agentSrv.failTasks(0)
	require.NoError(t, s.SendWork(t.Context(), newTaskEvent()))
	assert.Equal(t, 2, agentSrv.taskCount(), "the failed attempt must not count as a delivery")
}

// Partial failure still succeeds (best effort): the healthy node's acceptance
// carries the webhook. On redelivery the healthy node is skipped as a
// duplicate while the failing node is retried, and the webhook still returns
// success because the task is already placed on the healthy one.
func TestService_SendWork_partialFailureStillScheduled(t *testing.T) {
	bad, good := newFakeDispatchAgent(t), newFakeDispatchAgent(t)
	bad.failTasks(http.StatusServiceUnavailable)

	s := newTestService(t, filepath.Join(t.TempDir(), "config.yaml"))
	require.NoError(t, s.OnRegister(t.Context(), registerRequest("bad", bad.URL, "agent-token")))
	require.NoError(t, s.OnRegister(t.Context(), registerRequest("good", good.URL, "agent-token")))

	te := newTaskEvent()
	te.Task.MaxAllowedReplicas = 2

	require.NoError(t, s.SendWork(t.Context(), te))
	assert.Equal(t, 1, bad.taskCount())
	assert.Equal(t, 1, good.taskCount())

	// redelivery: good is skipped as a duplicate, bad may be retried; the
	// webhook still succeeds because good already holds the task
	require.NoError(t, s.SendWork(t.Context(), te))
	assert.Equal(t, 2, bad.taskCount(), "the failing node keeps being retried")
	assert.Equal(t, 1, good.taskCount(), "the accepting node is never retried")
}

// When every selected node fails (and none already holds the task), the
// webhook returns a non-2xx error naming each node's reason.
func TestService_SendWork_allNodesFailWithoutPriorSuccess(t *testing.T) {
	bad1, bad2 := newFakeDispatchAgent(t), newFakeDispatchAgent(t)
	bad1.failTasks(http.StatusServiceUnavailable)
	bad2.failTasks(http.StatusBadGateway)

	s := newTestService(t, filepath.Join(t.TempDir(), "config.yaml"))
	require.NoError(t, s.OnRegister(t.Context(), registerRequest("bad1", bad1.URL, "agent-token")))
	require.NoError(t, s.OnRegister(t.Context(), registerRequest("bad2", bad2.URL, "agent-token")))

	te := newTaskEvent()
	te.Task.MaxAllowedReplicas = 2

	err := s.SendWork(t.Context(), te)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "failed to send task to any node")
	assert.Contains(t, err.Error(), "bad1")
	assert.Contains(t, err.Error(), "bad2")
}

// A node deregistered between selection and delivery must not receive the
// task: its epoch changed, so StartTask refuses it before any HTTP call.
func TestService_SendWork_nodeRemovedAfterSelection(t *testing.T) {
	agentSrv := newFakeDispatchAgent(t)
	s, n := newDispatchService(t, agentSrv)

	// capture the view the scheduler would have selected
	epoch := n.Epoch()

	require.NoError(t, s.Deregister(t.Context(), DeregisterRequest{NodeName: n.Name}))

	te := newTaskEvent()
	err := n.StartTask(t.Context(), epoch, &te)
	require.ErrorIs(t, err, node.ErrNodeNotCurrent)
	assert.Equal(t, 0, agentSrv.taskCount())
}

// The same for a re-registration that points the node at a new address.
func TestService_SendWork_nodeReregisteredAfterSelection(t *testing.T) {
	oldAgent, newAgent := newFakeDispatchAgent(t), newFakeDispatchAgent(t)
	s, n := newDispatchService(t, oldAgent)

	epoch := n.Epoch()

	require.NoError(t, s.OnRegister(t.Context(), registerRequest("node1", newAgent.URL, "agent-token")))

	// the stale view cannot deliver to either the old or the new agent
	te := newTaskEvent()
	err := n.StartTask(t.Context(), epoch, &te)
	require.ErrorIs(t, err, node.ErrNodeNotCurrent)
	assert.Equal(t, 0, oldAgent.taskCount())
	assert.Equal(t, 0, newAgent.taskCount())

	// a fresh selection delivers to the new address
	require.NoError(t, s.SendWork(t.Context(), newTaskEvent()))
	assert.Equal(t, 0, oldAgent.taskCount())
	assert.Equal(t, 1, newAgent.taskCount())
}

// A config reload that removes the node bumps its epoch, so a task selected
// just before the reload is refused.
func TestService_SendWork_reloadRemovalBumpsEpoch(t *testing.T) {
	agentSrv := newFakeDispatchAgent(t)
	s, n := newDispatchService(t, agentSrv)

	epoch := n.Epoch()

	writeConfig(t, s.cfg.configFile, `
http:
  token: server-token
nodes: []
`)
	require.NoError(t, s.Reload())
	assert.Equal(t, node.Status(node.StatusRemoved), n.Status())

	te := newTaskEvent()
	require.ErrorIs(t, n.StartTask(t.Context(), epoch, &te), node.ErrNodeNotCurrent)
	assert.Equal(t, 0, agentSrv.taskCount())
}

// The ledger is concurrency-safe: many goroutines claiming the same delivery
// only ever produce one in-progress claim.
func TestDeliveryLedger_concurrentClaims(t *testing.T) {
	var l deliveryLedger
	taskID := newTaskEvent().Task.ID

	var claims atomic.Int32
	var wg sync.WaitGroup
	for range 32 {
		wg.Go(func() {
			commit, skip := l.claim(taskID, "node1")
			if !skip {
				claims.Add(1)
				commit(true)
			}
		})
	}
	wg.Wait()

	assert.Equal(t, int32(1), claims.Load())
}
