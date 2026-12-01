package agent

import (
	"sync"

	"github.com/autobrr/distribrr/pkg/task"

	"github.com/google/uuid"
	"github.com/pkg/errors"
)

// taskLimit bounds the remembered task IDs, like the server's ledger limit.
const taskLimit = 4096

// ErrShuttingDown is returned by StartTask after the agent began shutting
// down: it has deregistered (or is about to) and must reject new tasks
// instead of queuing them, while in-flight ones finish.
var ErrShuttingDown = errors.New("agent is shutting down, no longer accepting tasks")

// ErrTaskInFlight is returned when a request for a task arrives while the
// first attempt at that task is still running. It is refused rather than
// queued or made to wait: the sender (the server's redelivery) can rely on
// the in-flight attempt, and a second HTTP request must not block on it.
var ErrTaskInFlight = errors.New("task is already being handled")

// taskGuard makes one task idempotent on this agent: the first request for a
// task ID runs it, a concurrent duplicate is refused with ErrTaskInFlight, and
// a duplicate after the task was accepted returns success without adding the
// torrent again. Only successful outcomes are remembered, so a genuine
// failure can be retried. The zero value is ready to use.
type taskGuard struct {
	m        sync.Mutex
	complete map[uuid.UUID]struct{}
	active   map[uuid.UUID]struct{}
	order    []uuid.UUID
	limit    int
}

// acquire decides what a new request for t may do:
//   - a non-nil finish with a nil error: this request owns the attempt and
//     must call finish with its outcome;
//   - ErrTaskInFlight: an attempt is already running;
//   - both nil: the task already succeeded, so the caller returns success
//     without doing anything.
//
// Tasks without an ID are never deduplicated.
func (g *taskGuard) acquire(t task.Task) (func(error), error) {
	if t.ID == uuid.Nil {
		return func(error) {}, nil
	}

	g.m.Lock()
	defer g.m.Unlock()

	if g.complete == nil {
		g.complete = make(map[uuid.UUID]struct{})
	}
	if g.active == nil {
		g.active = make(map[uuid.UUID]struct{})
	}

	if _, ok := g.complete[t.ID]; ok {
		return nil, nil
	}

	if _, ok := g.active[t.ID]; ok {
		return nil, errors.Wrapf(ErrTaskInFlight, "task %s", t.ID)
	}

	g.active[t.ID] = struct{}{}

	return func(outcome error) {
		g.m.Lock()
		defer g.m.Unlock()

		delete(g.active, t.ID)

		if outcome == nil {
			g.complete[t.ID] = struct{}{}
			g.order = append(g.order, t.ID)
			g.evict()
		}
	}, nil
}

// evict drops the oldest completed entries until the guard fits its limit.
// Callers hold g.m.
func (g *taskGuard) evict() {
	limit := g.limit
	if limit == 0 {
		limit = taskLimit
	}

	for len(g.order) > limit {
		oldest := g.order[0]
		g.order = g.order[1:]
		delete(g.complete, oldest)
	}
}
