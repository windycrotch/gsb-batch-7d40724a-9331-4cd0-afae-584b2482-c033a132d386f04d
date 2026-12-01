package scenarios

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/autobrr/distribrr/internal/testharness"
	"github.com/autobrr/distribrr/pkg/server"

	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A redelivered webhook must add the torrent to an agent at most once, and the
// redelivery still answers 201 because the node already holds the task.
func TestRedelivery(t *testing.T) {

	t.Run("same task posted twice adds once per node and returns 201 both times", func(t *testing.T) {
		e := newEnv(t)

		a, q := e.agent(t, "node1", nil)
		e.WaitReady(t, a)

		tk := e.release("Redeliver.Release-GRP", 10*mb)
		tk.ID = uuid.New()

		status, body := e.Webhook(t, tk)
		require.Equal(t, http.StatusCreated, status, body)
		require.Len(t, q.Added(), 1)

		// autobrr redelivers the identical webhook after a timeout
		status, body = e.Webhook(t, tk)
		require.Equal(t, http.StatusCreated, status, body)
		assert.Len(t, q.Added(), 1, "the redelivery must not add the torrent again")

		// the agent also never re-fetched the .torrent for the duplicate
		assert.Equal(t, 1, e.tracker.Downloads("Redeliver.Release-GRP"))
	})

	t.Run("payload without an id is deduplicated from its content", func(t *testing.T) {
		e := newEnv(t)

		a, q := e.agent(t, "node1", nil)
		e.WaitReady(t, a)

		// a realistic autobrr payload: no id field at all; the server derives
		// one from the download url, name and indexer
		tk := e.release("NoID.Release-GRP", 10*mb)
		require.Equal(t, uuid.Nil, tk.ID)

		status, body := e.Webhook(t, tk)
		require.Equal(t, http.StatusCreated, status, body)
		require.Len(t, q.Added(), 1)

		// the redelivered, id-less payload resolves to the same derived id
		status, body = e.Webhook(t, tk)
		require.Equal(t, http.StatusCreated, status, body)
		assert.Len(t, q.Added(), 1, "id-less redelivery must not add the torrent again")
	})

	t.Run("two replicas redelivered stay one add each", func(t *testing.T) {
		e := newEnv(t)

		first, firstQbit := e.agent(t, "node1", nil)
		second, secondQbit := e.agent(t, "node2", nil)
		e.WaitReady(t, first, second)

		tk := e.release("RedeliverReplicas.Release-GRP", 10*mb)
		tk.ID = uuid.New()
		tk.MaxAllowedReplicas = 2

		status, body := e.Webhook(t, tk)
		require.Equal(t, http.StatusCreated, status, body)
		assert.Len(t, firstQbit.Added(), 1)
		assert.Len(t, secondQbit.Added(), 1)

		status, body = e.Webhook(t, tk)
		require.Equal(t, http.StatusCreated, status, body)
		assert.Len(t, firstQbit.Added(), 1)
		assert.Len(t, secondQbit.Added(), 1)
	})

	t.Run("distinct task ids are independent", func(t *testing.T) {
		e := newEnv(t)

		a, q := e.agent(t, "node1", nil)
		e.WaitReady(t, a)

		first := e.release("One.Release-GRP", 10*mb)
		first.ID = uuid.New()
		second := e.release("Two.Release-GRP", 10*mb)
		second.ID = uuid.New()

		status, body := e.Webhook(t, first)
		require.Equal(t, http.StatusCreated, status, body)
		status, body = e.Webhook(t, second)
		require.Equal(t, http.StatusCreated, status, body)

		assert.Len(t, q.Added(), 2, "different tasks are not deduplicated")
	})
}

// A node deregistered after the task was selected must not receive it, and
// stays out across the health checks that follow. The second agent still
// carries the webhook.
func TestDeliveryAfterDeregister(t *testing.T) {

	t.Run("removed node is skipped once marked removed, and never revived by a health check", func(t *testing.T) {
		e := newEnv(t)

		removed, removedQbit := e.agent(t, "removed", nil)
		stays, staysQbit := e.agent(t, "stays", nil)
		e.WaitReady(t, removed, stays)

		// mark the node removed the way an agent shutdown (or a config reload)
		// would, before dispatching
		removed.Stop()
		e.WaitNode(t, "removed", "REMOVED", testharness.WaitTimeout)

		// let several health check rounds run; the node must stay REMOVED
		time.Sleep(200 * time.Millisecond)
		n, _ := e.Node(t, "removed")
		require.Equal(t, "REMOVED", n.Status)

		tk := e.release("Removed.Release-GRP", 10*mb)
		tk.ID = uuid.New()
		tk.MaxAllowedReplicas = 2

		status, body := e.Webhook(t, tk)
		require.Equal(t, http.StatusCreated, status, body)
		assert.Empty(t, removedQbit.Added(), "the removed node never gets the task")
		assert.Len(t, staysQbit.Added(), 1)
	})

	t.Run("node removed by a config reload stays removed until it registers again", func(t *testing.T) {
		e := newEnv(t)

		a, _ := e.agent(t, "node1", nil)
		e.WaitReady(t, a)

		e.ReloadServer(t, func(cfg *server.Config) {
			cfg.Nodes = nil
		})
		e.WaitNode(t, "node1", "REMOVED", testharness.WaitTimeout)

		// health checks and the agent's own registration polls must not revive it
		time.Sleep(400 * time.Millisecond)
		n, ok := e.Node(t, "node1")
		require.True(t, ok)
		assert.Equal(t, "REMOVED", n.Status)

		tk := e.release("ReloadedOut.Release-GRP", 10*mb)
		tk.ID = uuid.New()

		status, _ := e.Webhook(t, tk)
		assert.Equal(t, http.StatusBadGateway, status, "no ready node remains")

		// re-registering brings it back, under the same name
		a.Restart()
		e.WaitReady(t, a)

		status, body := e.Webhook(t, e.release("Back.Release-GRP", 10*mb))
		require.Equal(t, http.StatusCreated, status, body)
	})
}

// A task selected just before a node is moved out of the config must not be
// delivered to it: the node's generation changes on removal, so the dispatch
// guard rejects the stale selection. A second ready node takes the task.
func TestDeliveryReloadRemovalRace(t *testing.T) {

	e := newEnv(t)

	moved, movedQbit := e.agent(t, "moved", nil)
	stays, staysQbit := e.agent(t, "stays", nil)
	e.WaitReady(t, moved, stays)

	// move only "moved" out of the server config, as a SIGHUP reload would;
	// "stays" remains a configured, ready node
	e.ReloadServer(t, func(cfg *server.Config) {
		kept := cfg.Nodes[:0]
		for _, n := range cfg.Nodes {
			if n != nil && n.Name != "moved" {
				kept = append(kept, n)
			}
		}
		cfg.Nodes = kept
	})
	e.WaitNode(t, "moved", "REMOVED", testharness.WaitTimeout)
	e.WaitNode(t, "stays", "READY", testharness.WaitTimeout)

	tk := e.release("RaceRemove.Release-GRP", 10*mb)
	tk.ID = uuid.New()
	tk.MaxAllowedReplicas = 2

	status, body := e.Webhook(t, tk)
	require.Equal(t, http.StatusCreated, status, body)
	assert.Empty(t, movedQbit.Added())
	assert.Len(t, staysQbit.Added(), 1)

	// the moved node stays REMOVED even though its agent is still running and
	// polling the server; it only returns when it registers again
	time.Sleep(400 * time.Millisecond)
	n, _ := e.Node(t, "moved")
	assert.Equal(t, "REMOVED", n.Status)
}

// A re-registration on a new address keeps one node, not a duplicate. The
// restarted agent only receives tasks picked after it came back, and a task
// that succeeded before the restart is not re-added on redelivery.
func TestDeliveryReregisterNewAddress(t *testing.T) {

	e := newEnv(t)

	a, q := e.agent(t, "node1", nil)
	e.WaitReady(t, a)

	// the task is delivered once to the old incarnation
	tk := e.release("Reregistered.Release-GRP", 10*mb)
	tk.ID = uuid.New()

	status, body := e.Webhook(t, tk)
	require.Equal(t, http.StatusCreated, status, body)
	assert.Len(t, q.Added(), 1)

	// restart on a new port: same name, re-registered at the new address
	a.Stop()
	a.Restart()
	e.WaitReady(t, a)

	nodes := e.Nodes(t)
	require.Len(t, nodes, 1, "a restart is one node, not a duplicate")
	assert.Equal(t, a.URL(), nodes[0].Addr)

	// redelivery of the already-handled task is still 201 but adds nothing
	status, body = e.Webhook(t, tk)
	require.Equal(t, http.StatusCreated, status, body)
	assert.Len(t, q.Added(), 1, "the redelivery must not add the torrent again")

	// a fresh task selected after the restart reaches the new incarnation
	next := e.release("ReregisteredNext.Release-GRP", 10*mb)
	next.ID = uuid.New()
	status, body = e.Webhook(t, next)
	require.Equal(t, http.StatusCreated, status, body)
	assert.Len(t, q.Added(), 2)
}

// Both scheduler strategies keep working while a node is removed mid-life:
// least_active and round_robin only ever consider READY nodes.
func TestSchedulingWithRemovedNode(t *testing.T) {

	for _, schedulerType := range []string{"least_active", "round_robin"} {
		t.Run(schedulerType, func(t *testing.T) {
			e := newEnv(t)

			gone, _ := e.agent(t, "gone", nil)
			keep, keepQbit := e.agent(t, "keep", nil)
			e.WaitReady(t, gone, keep)

			gone.Stop()
			e.WaitNode(t, "gone", "REMOVED", testharness.WaitTimeout)

			for i := range 3 {
				tk := e.release(fmt.Sprintf("Schedule%s%d.Release-GRP", schedulerType, i), 10*mb)
				tk.SchedulerType = schedulerType

				status, body := e.Webhook(t, tk)
				require.Equal(t, http.StatusCreated, status, body)
			}

			assert.Len(t, keepQbit.Added(), 3)
		})
	}
}

// A graceful agent shutdown deregisters first, so the server stops selecting
// it, then waits for in-flight work. After it is gone the remaining node takes
// the task, and a restart re-registers the same name.
func TestAgentGracefulShutdown(t *testing.T) {

	t.Run("graceful stop deregisters before the server schedules again", func(t *testing.T) {
		e := newEnv(t)

		stopping, stoppingQbit := e.agent(t, "stopping", nil)
		keep, keepQbit := e.agent(t, "keep", nil)
		e.WaitReady(t, stopping, keep)

		// one task lands on both before the shutdown
		tk := e.release("BeforeStop.Release-GRP", 10*mb)
		tk.ID = uuid.New()
		tk.MaxAllowedReplicas = 2
		status, body := e.Webhook(t, tk)
		require.Equal(t, http.StatusCreated, status, body)
		assert.Len(t, stoppingQbit.Added(), 1)
		assert.Len(t, keepQbit.Added(), 1)

		// graceful stop: deregister (server marks REMOVED) then drain in-flight
		stopping.Stop()
		e.WaitNode(t, "stopping", "REMOVED", testharness.WaitTimeout)

		next := e.release("AfterStop.Release-GRP", 10*mb)
		next.ID = uuid.New()
		next.MaxAllowedReplicas = 2

		status, body = e.Webhook(t, next)
		require.Equal(t, http.StatusCreated, status, body)
		assert.Len(t, stoppingQbit.Added(), 1, "no task reaches the stopped agent")
		assert.Len(t, keepQbit.Added(), 2)
	})

	t.Run("restarted agent re-registers and resumes taking tasks", func(t *testing.T) {
		e := newEnv(t)

		a, q := e.agent(t, "node1", nil)
		e.WaitReady(t, a)

		a.Stop()
		e.WaitNode(t, "node1", "REMOVED", testharness.WaitTimeout)

		a.Restart()
		e.WaitReady(t, a)

		tk := e.release("Resumed.Release-GRP", 10*mb)
		tk.ID = uuid.New()

		status, body := e.Webhook(t, tk)
		require.Equal(t, http.StatusCreated, status, body)
		assert.Len(t, q.Added(), 1)
	})
}
