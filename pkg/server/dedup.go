package server

import (
	"sync"

	"github.com/google/uuid"
)

// deliveredLimit bounds the memory a deliveryLedger may hold. autobrr can
// redeliver a webhook at any time, so ledger entries must not grow forever;
// the oldest entries are evicted once the limit is reached. The window is far
// larger than the lifetime of one webhook dispatch.
const deliveredLimit = 4096

// deliveryKey identifies one delivery: a task on one node. The same task
// event may legitimately reach different nodes (replicas), but one node must
// accept it at most once.
type deliveryKey struct {
	taskID uuid.UUID
	node   string
}

// deliveryLedger records the task events already accepted by each node, so a
// redelivered webhook cannot schedule the same task on the same node twice.
// Only successful deliveries are recorded. The zero value is ready to use.
type deliveryLedger struct {
	m     sync.Mutex
	done  map[deliveryKey]struct{}
	order []deliveryKey
	limit int
}

// claim reports whether a delivery of taskID to node may proceed. It returns
// false when that node already accepted the task, in which case the caller
// must skip it. On success it marks the delivery as in progress; the caller
// commits it with success, or releases it on failure so a retry can try again.
func (l *deliveryLedger) claim(taskID uuid.UUID, node string) (func(bool), bool) {
	// a task without an id cannot be deduplicated safely
	if taskID == uuid.Nil {
		return func(bool) {}, false
	}

	key := deliveryKey{taskID: taskID, node: node}

	l.m.Lock()
	defer l.m.Unlock()

	if l.done == nil {
		l.done = make(map[deliveryKey]struct{})
	}
	if _, ok := l.done[key]; ok {
		return nil, true
	}

	l.done[key] = struct{}{}
	committed := false

	return func(success bool) {
		l.m.Lock()
		defer l.m.Unlock()

		if committed {
			return
		}
		committed = true

		if !success {
			delete(l.done, key)
			return
		}

		l.order = append(l.order, key)
		l.evict()
	}, false
}

// evict drops the oldest entries until the ledger fits its limit. Callers
// hold l.m.
func (l *deliveryLedger) evict() {
	limit := l.limit
	if limit == 0 {
		limit = deliveredLimit
	}

	for len(l.order) > limit {
		oldest := l.order[0]
		l.order = l.order[1:]
		// an entry may already be gone if its claim was released after eviction
		delete(l.done, oldest)
	}
}
