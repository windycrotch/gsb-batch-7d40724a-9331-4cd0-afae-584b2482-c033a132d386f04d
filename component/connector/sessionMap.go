package connector

import (
	"errors"
	"sync"
	"sync/atomic"
)

// SessionMap is the goroutine-safe registry of live connector agents, keyed
// by session id.
//
// Invariants maintained by this type:
//   - Register inserts a session at most once: a repeated registration of the
//     same agent (e.g. a duplicated handshake on one connection) is a no-op
//     and never inflates the counter.
//   - Unregister removes a session at most once: repeated cleanup (timeout,
//     client disconnect and server shutdown racing each other) decrements the
//     counter only for the entry that was actually stored. The counter is
//     therefore always equal to the number of entries in the map and can never
//     go negative.
type SessionMap struct {
	sessions sync.Map // int64(session id) -> Agent
	counter  int64    // atomic; number of currently registered sessions
}

// Register inserts a into the table. It returns true only when this call
// actually created the entry (and therefore owns the one counter increment).
// A duplicate registration for an existing session id returns false and leaves
// the counter untouched.
func (s *SessionMap) Register(a Agent) bool {
	if a == nil || a.GetSession() == nil {
		return false
	}
	id := a.GetSession().GetSessionId()
	if _, loaded := s.sessions.LoadOrStore(id, a); loaded {
		return false
	}
	atomic.AddInt64(&s.counter, 1)
	return true
}

// AddSession keeps the historical API. It is idempotent: calling it twice for
// the same agent registers the session only once.
func (s *SessionMap) AddSession(a Agent) {
	s.Register(a)
}

// Unregister removes a's session from the table. It returns true only when
// this call performed the deletion (and therefore owns the counter decrement).
// A repeated cleanup for an already removed session returns false and does not
// touch the counter.
func (s *SessionMap) Unregister(a Agent) bool {
	if a == nil || a.GetSession() == nil {
		return false
	}
	return s.RemoveSession(a.GetSession().GetSessionId())
}

// DelSession keeps the historical API and is idempotent.
func (s *SessionMap) DelSession(a Agent) {
	s.Unregister(a)
}

// RemoveSession removes the session with the given id. It is safe to call
// repeatedly and from concurrent goroutines; only the effective deletion
// decrements the counter.
func (s *SessionMap) RemoveSession(id int64) bool {
	if _, loaded := s.sessions.LoadAndDelete(id); !loaded {
		return false
	}
	atomic.AddInt64(&s.counter, -1)
	return true
}

func (s *SessionMap) GetAgent(sessionId int64) (Agent, error) {
	a, ok := s.sessions.Load(sessionId)
	if !ok || a == nil {
		return nil, errors.New("No Sesssion found")
	}
	return a.(Agent), nil
}

// GetSession returns the registered agent for the session id. The boolean
// reports presence without allocating an error.
func (s *SessionMap) GetSession(sessionId int64) (Agent, bool) {
	a, ok := s.sessions.Load(sessionId)
	if !ok || a == nil {
		return nil, false
	}
	return a.(Agent), true
}

// Range iterates the table. The iteration order is unspecified.
func (s *SessionMap) Range(f func(k, v interface{}) bool) {
	s.sessions.Range(f)
}

// GetSessionCount returns the atomic session counter as int32 (historical
// API used by the session RPC services).
func (s *SessionMap) GetSessionCount() int32 {
	return int32(atomic.LoadInt64(&s.counter))
}

// Count returns the current number of registered sessions.
func (s *SessionMap) Count() int64 {
	return atomic.LoadInt64(&s.counter)
}

// SessionIDs returns a snapshot of all registered session ids. It is intended
// for diagnostics and verification.
func (s *SessionMap) SessionIDs() []int64 {
	ids := make([]int64, 0, s.Count())
	s.sessions.Range(func(k, _ interface{}) bool {
		if id, ok := k.(int64); ok {
			ids = append(ids, id)
		}
		return true
	})
	return ids
}
