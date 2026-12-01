package connector

import (
	"net"
	"sync"
	"testing"
	"time"

	"github.com/kudoochui/kudos/rpc"
)

// fakeAgent is a minimal Agent implementation for SessionMap tests.
type fakeAgent struct {
	session *rpc.Session
}

func newFakeAgent() *fakeAgent {
	return &fakeAgent{session: rpc.NewSession("test-node")}
}

func (f *fakeAgent) Write(data *[]byte)                      {}
func (f *fakeAgent) LocalAddr() net.Addr                     { return nil }
func (f *fakeAgent) RemoteAddr() net.Addr                    { return nil }
func (f *fakeAgent) Close()                                  {}
func (f *fakeAgent) UserData() interface{}                   { return nil }
func (f *fakeAgent) SetUserData(data interface{})            {}
func (f *fakeAgent) GetSession() *rpc.Session                { return f.session }
func (f *fakeAgent) PushMessage(routeId uint32, data []byte) {}
func (f *fakeAgent) KickMessage(reason string)               {}

func TestSessionMapRegisterAndLookup(t *testing.T) {
	m := &SessionMap{}
	if got := m.GetSessionCount(); got != 0 {
		t.Fatalf("empty map count = %d, want 0", got)
	}

	a := newFakeAgent()
	id := a.GetSession().GetSessionId()

	if !m.Register(a) {
		t.Fatal("first Register must report newly inserted")
	}
	if got := m.GetSessionCount(); got != 1 {
		t.Fatalf("count after register = %d, want 1", got)
	}
	if got, err := m.GetAgent(id); err != nil || got != Agent(a) {
		t.Fatalf("GetAgent(%d) = %v, %v; want the registered agent", id, got, err)
	}
	if got, ok := m.GetSession(id); !ok || got != Agent(a) {
		t.Fatalf("GetSession(%d) ok=%v; want registered agent", id, ok)
	}
	if ids := m.SessionIDs(); len(ids) != 1 || ids[0] != id {
		t.Fatalf("SessionIDs = %v, want [%d]", ids, id)
	}
}

// Repeated handshake on the same connection re-registers the same agent and
// must not create a duplicate entry or inflate the counter.
func TestSessionMapDuplicateRegisterIsIdempotent(t *testing.T) {
	m := &SessionMap{}
	a := newFakeAgent()

	if !m.Register(a) {
		t.Fatal("first register should insert")
	}
	for i := 0; i < 5; i++ {
		if m.Register(a) {
			t.Fatalf("duplicate register #%d must return false", i)
		}
	}
	if got := m.GetSessionCount(); got != 1 {
		t.Fatalf("count after repeated handshake = %d, want 1", got)
	}
	if len(m.SessionIDs()) != 1 {
		t.Fatalf("table size = %d, want 1", len(m.SessionIDs()))
	}

	// The historical AddSession/DelSession API must share the same semantics.
	m.AddSession(a)
	if got := m.GetSessionCount(); got != 1 {
		t.Fatalf("AddSession duplicate changed count to %d", got)
	}
}

// Timeout, client disconnect and server shutdown can all call cleanup; every
// path must remove the entry once and never drive the counter negative.
func TestSessionMapRepeatedCleanupNeverNegative(t *testing.T) {
	m := &SessionMap{}
	a := newFakeAgent()
	b := newFakeAgent()

	m.AddSession(a)
	m.AddSession(b)
	if got := m.GetSessionCount(); got != 2 {
		t.Fatalf("count = %d, want 2", got)
	}

	if !m.Unregister(a) {
		t.Fatal("first Unregister must remove")
	}
	if m.Unregister(a) {
		t.Fatal("second Unregister of same agent must be a no-op")
	}
	m.DelSession(a) // historical API, third cleanup
	if got := m.GetSessionCount(); got != 1 {
		t.Fatalf("count after repeated a cleanup = %d, want 1", got)
	}

	// Remove by id repeatedly, including an unknown id.
	if !m.RemoveSession(b.GetSession().GetSessionId()) {
		t.Fatal("RemoveSession(b) should delete")
	}
	if m.RemoveSession(b.GetSession().GetSessionId()) {
		t.Fatal("second RemoveSession(b) must be false")
	}
	if m.RemoveSession(999999999) {
		t.Fatal("RemoveSession unknown id must be false")
	}
	m.DelSession(b)

	if got := m.GetSessionCount(); got != 0 {
		t.Fatalf("final count = %d, want 0", got)
	}
	if m.Count() < 0 {
		t.Fatalf("counter went negative: %d", m.Count())
	}
	if len(m.SessionIDs()) != 0 {
		t.Fatalf("table not empty: %v", m.SessionIDs())
	}

	// Cleanup on a fresh empty map must stay at zero.
	m.DelSession(newFakeAgent())
	if got := m.GetSessionCount(); got != 0 {
		t.Fatalf("cleanup on empty map count = %d, want 0", got)
	}
}

func TestSessionMapConcurrentRegisterAndCleanup(t *testing.T) {
	m := &SessionMap{}
	const n = 200

	var wg sync.WaitGroup
	agents := make([]*fakeAgent, n)
	for i := 0; i < n; i++ {
		agents[i] = newFakeAgent()
	}

	// Register all concurrently.
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(a *fakeAgent) {
			defer wg.Done()
			m.Register(a)
		}(agents[i])
	}
	wg.Wait()
	if got := m.GetSessionCount(); got != n {
		t.Fatalf("concurrent register count = %d, want %d", got, n)
	}

	// Each agent is cleaned up by three racing paths (timeout / disconnect /
	// shutdown); exactly one decrement must land per session.
	for i := 0; i < n; i++ {
		wg.Add(3)
		a := agents[i]
		go func() { defer wg.Done(); m.Unregister(a) }()
		go func() { defer wg.Done(); m.DelSession(a) }()
		go func() { defer wg.Done(); m.RemoveSession(a.GetSession().GetSessionId()) }()
	}
	wg.Wait()

	if got := m.GetSessionCount(); got != 0 {
		t.Fatalf("after racing cleanups count = %d, want 0", got)
	}
	if c := m.Count(); c < 0 {
		t.Fatalf("counter negative after racing cleanup: %d", c)
	}
}

func TestWaitGroupTimeout(t *testing.T) {
	// Empty WaitGroup returns immediately true.
	var empty sync.WaitGroup
	if !WaitGroupTimeout(&empty, time.Second) {
		t.Fatal("empty wg should complete immediately")
	}

	// A wg that never reaches zero must time out instead of blocking. Use a
	// dedicated wg that is never reused (the detached waiter exits once the
	// test releases it).
	var stuck sync.WaitGroup
	stuck.Add(1)
	start := time.Now()
	if WaitGroupTimeout(&stuck, 50*time.Millisecond) {
		t.Fatal("non-zero wg should time out")
	}
	if d := time.Since(start); d > 2*time.Second {
		t.Fatalf("WaitGroupTimeout blocked for %v", d)
	}
	stuck.Done()

	// A wg completed before the budget returns true.
	var completing sync.WaitGroup
	completing.Add(1)
	go func() { time.Sleep(30 * time.Millisecond); completing.Done() }()
	if !WaitGroupTimeout(&completing, time.Second) {
		t.Fatal("wg should complete within budget")
	}
}
