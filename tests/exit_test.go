package tests

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pojol/braid/core"
	"github.com/pojol/braid/core/actor"
	"github.com/pojol/braid/core/node"
	"github.com/pojol/braid/router/msg"
	"github.com/pojol/braid/tests/mock"
	"github.com/stretchr/testify/assert"
)

// mockExitActor is a test actor used to observe exit-boundary behavior:
//   - "ping":    simple sync handler, proves the actor serves traffic
//   - "slow":    blocks the handler for `sleepMs` milliseconds (req field)
//   - "reenter": issues a reentrant call to req fields `target`/`event` and
//     exposes the returned IFuture through exitReenterFuture
//
// It also registers a 100ms periodic timer that increments exitTimerTick.
type mockExitActor struct {
	*actor.Runtime
}

var exitTimerTick int32
var exitPingCount int32

// exitReenterFuture stores the latest core.IFuture issued by the "reenter"
// handler so tests can observe its completion state.
var exitReenterFuture atomic.Value

func newMockExitActor(p core.IActorBuilder) core.IActor {
	return &mockExitActor{
		Runtime: &actor.Runtime{Id: p.GetID(), Ty: p.GetType(), Sys: p.GetSystem()},
	}
}

func (a *mockExitActor) Init(ctx context.Context) {
	a.Runtime.Init(ctx)

	a.OnEvent("ping", func(ctx core.ActorContext) core.IChain {
		return &actor.DefaultChain{
			Handler: func(w *msg.Wrapper) error {
				atomic.AddInt32(&exitPingCount, 1)
				w.ToBuilder().WithResCustomFields(msg.Attr{Key: "pong", Value: "pong"})
				return nil
			},
		}
	})

	a.OnEvent("slow", func(ctx core.ActorContext) core.IChain {
		return &actor.DefaultChain{
			Handler: func(w *msg.Wrapper) error {
				time.Sleep(time.Duration(msg.GetReqCustomField[int](w, "sleepMs")) * time.Millisecond)
				return nil
			},
		}
	})

	a.OnEvent("reenter", func(ctx core.ActorContext) core.IChain {
		return &actor.DefaultChain{
			Handler: func(w *msg.Wrapper) error {
				target := msg.GetReqCustomField[string](w, "target")
				event := msg.GetReqCustomField[string](w, "event")

				future := ctx.ReenterCall(target, "mockexit", event, w)
				exitReenterFuture.Store(future)

				return nil
			},
		}
	})

	a.OnTimer(0, 100, func(i interface{}) error {
		atomic.AddInt32(&exitTimerTick, 1)
		return nil
	}, nil)
}

func buildExitTestNode(nodeID string) core.INode {
	factory := mock.BuildActorFactory()
	factory.Constructors["mockexit"] = &core.ActorConstructor{
		ID:          "mockexit",
		Name:        "mockexit",
		Weight:      20,
		Constructor: newMockExitActor,
		NodeUnique:  false,
		Dynamic:     true, // registered manually with explicit ids
		Options:     make(map[string]string),
	}
	loader := mock.BuildDefaultActorLoader(factory)

	nod := node.BuildProcessWithOption(
		core.NodeWithID(nodeID),
		core.NodeWithLoader(loader),
		core.NodeWithFactory(factory),
	)
	nod.Init()
	return nod
}

func exitNode(nod core.INode) {
	wg := sync.WaitGroup{}
	nod.System().Exit(&wg)
	wg.Wait()
}

// waitFor polls cond until it holds or d elapses.
func waitFor(d time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(d)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(10 * time.Millisecond)
	}
	return cond()
}

// waitExitFuture polls until the "reenter" handler stored a future to observe.
func waitExitFuture(t *testing.T, d time.Duration) core.IFuture {
	t.Helper()
	var f core.IFuture
	ok := waitFor(d, func() bool {
		if v := exitReenterFuture.Load(); v != nil {
			f = v.(core.IFuture)
			return true
		}
		return false
	})
	if !ok {
		t.Fatal("reenter future was not exposed by the handler")
	}
	return f
}

// TestExitReenterDrainsInFlight covers "退出中重入": a reentrant call that is
// still in flight when the actor starts exiting must reach a deterministic
// result (here: success, because the callee answers within the drain window)
// instead of hanging the caller forever.
//
// Observing the future: the handler exposes the IFuture; the test attaches a
// Then callback (runs on completion) and polls IsCompleted().
func TestExitReenterDrainsInFlight(t *testing.T) {
	exitReenterFuture = atomic.Value{}

	nod := buildExitTestNode("test-exit-reenter-ok")
	defer exitNode(nod)

	_, err := nod.System().Loader("mockexit").WithID("exit-callee-ok").Register(context.TODO())
	assert.Nil(t, err)
	_, err = nod.System().Loader("mockexit").WithID("exit-caller-ok").Register(context.TODO())
	assert.Nil(t, err)

	// Ask the caller to make a reentrant call to the callee's 2s slow handler.
	m := msg.NewBuilder(context.TODO()).WithReqCustomFields(
		msg.Attr{Key: "target", Value: "exit-callee-ok"},
		msg.Attr{Key: "event", Value: "slow"},
		msg.Attr{Key: "sleepMs", Value: 2000},
	).Build()
	err = nod.System().Call("exit-caller-ok", "mockexit", "reenter", m)
	assert.Nil(t, err)

	future := waitExitFuture(t, 2*time.Second)

	// Observe completion through Then; the callback fires exactly once when
	// the future reaches its deterministic state.
	done := make(chan error, 1)
	future.Then(func(w *msg.Wrapper) { done <- w.Err })

	// Start the exit while the reentrant call is in flight.
	start := time.Now()
	err = nod.System().Unregister("exit-caller-ok", "mockexit")
	assert.Nil(t, err)

	// The exit waited for the in-flight reentrant call (bounded by the 10s
	// drain window; the callee answers in ~2s).
	assert.Less(t, time.Since(start), 8*time.Second)

	// The future completed — no hang — with the actual result (nil error).
	assert.True(t, future.IsCompleted())
	select {
	case err := <-done:
		assert.Nil(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("reenter future Then callback never fired")
	}
}

// TestExitReenterSlowCallee covers the failure branch of "退出中重入": the
// callee is slower than the caller's exit drain window, so the waiting future
// must complete with a recognizable error in bounded time rather than hang.
func TestExitReenterSlowCallee(t *testing.T) {
	exitReenterFuture = atomic.Value{}

	nod := buildExitTestNode("test-exit-reenter-slow")
	defer exitNode(nod)

	_, err := nod.System().Loader("mockexit").WithID("exit-callee-slow").Register(context.TODO())
	assert.Nil(t, err)
	_, err = nod.System().Loader("mockexit").WithID("exit-caller-slow").Register(context.TODO())
	assert.Nil(t, err)

	// The callee sleeps 8s, longer than the caller-side call timeout (5s), so
	// the reentrant call cannot succeed before the caller's exit drain ends.
	m := msg.NewBuilder(context.TODO()).WithReqCustomFields(
		msg.Attr{Key: "target", Value: "exit-callee-slow"},
		msg.Attr{Key: "event", Value: "slow"},
		msg.Attr{Key: "sleepMs", Value: 8000},
	).Build()
	err = nod.System().Call("exit-caller-slow", "mockexit", "reenter", m)
	assert.Nil(t, err)

	future := waitExitFuture(t, 2*time.Second)

	done := make(chan error, 1)
	future.Then(func(w *msg.Wrapper) { done <- w.Err })

	start := time.Now()
	err = nod.System().Unregister("exit-caller-slow", "mockexit")
	assert.Nil(t, err)

	// Bounded: the exit does not wait for the 8s callee handler.
	assert.Less(t, time.Since(start), 9*time.Second)

	// The future reached a deterministic, recognizable error — not a hang.
	assert.True(t, future.IsCompleted())
	select {
	case err := <-done:
		assert.NotNil(t, err)
	case <-time.After(2 * time.Second):
		t.Fatal("reenter future Then callback never fired")
	}
}

// TestExitCallAfterExit covers "退出后调用": once the actor has exited, new
// calls must fail fast with a clear reason (core.ErrActorExited at the system
// boundary, core.ErrActorExiting at the actor boundary) instead of blocking
// or degrading into an address-book "unknown actor".
func TestExitCallAfterExit(t *testing.T) {
	nod := buildExitTestNode("test-exit-call")
	defer exitNode(nod)

	act, err := nod.System().Loader("mockexit").WithID("exit-gone").Register(context.TODO())
	assert.Nil(t, err)

	// Sanity: the actor serves traffic before exit.
	err = nod.System().Call("exit-gone", "mockexit", "ping", msg.NewBuilder(context.TODO()).Build())
	assert.Nil(t, err)

	err = nod.System().Unregister("exit-gone", "mockexit")
	assert.Nil(t, err)

	// Call after exit: fast and with a clear reason.
	start := time.Now()
	err = nod.System().Call("exit-gone", "mockexit", "ping", msg.NewBuilder(context.TODO()).Build())
	assert.Error(t, err)
	assert.True(t, errors.Is(err, core.ErrActorExited), "expected ErrActorExited, got %v", err)
	assert.Less(t, time.Since(start), time.Second)

	// Send after exit: same fast failure.
	err = nod.System().Send("exit-gone", "mockexit", "ping", msg.NewBuilder(context.TODO()).Build())
	assert.Error(t, err)
	assert.True(t, errors.Is(err, core.ErrActorExited), "expected ErrActorExited, got %v", err)

	// Actor-level boundary: the mailbox rejects new external messages.
	err = act.Received(msg.NewBuilder(context.TODO()).Build())
	assert.Error(t, err)
	assert.True(t, errors.Is(err, core.ErrActorExiting), "expected ErrActorExiting, got %v", err)

	// ReenterCall after exit: the future is already completed with a
	// recognizable error instead of hanging.
	future := act.ReenterCall("exit-gone", "mockexit", "ping", msg.NewBuilder(context.TODO()).Build())
	assert.True(t, waitFor(time.Second, future.IsCompleted))

	reenterErr := make(chan error, 1)
	future.Then(func(w *msg.Wrapper) { reenterErr <- w.Err })
	select {
	case err := <-reenterErr:
		assert.True(t, errors.Is(err, core.ErrActorExiting), "expected ErrActorExiting, got %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("reenter future Then callback never fired")
	}
}

// TestExitTimerBoundary covers "定时器越过退出边界": once the exit begins, no
// timer business callback may fire anymore, and after Exit returns the
// business counter must be stable.
func TestExitTimerBoundary(t *testing.T) {
	nod := buildExitTestNode("test-exit-timer")
	defer exitNode(nod)

	_, err := nod.System().Loader("mockexit").WithID("exit-timer").Register(context.TODO())
	assert.Nil(t, err)

	atomic.StoreInt32(&exitTimerTick, 0)
	time.Sleep(550 * time.Millisecond)
	running := atomic.LoadInt32(&exitTimerTick)
	assert.True(t, running >= 3, "timer should be ticking before exit, got %v", running)

	err = nod.System().Unregister("exit-timer", "mockexit")
	assert.Nil(t, err)

	// After the exit returned, the counter must not move anymore.
	stopped := atomic.LoadInt32(&exitTimerTick)
	time.Sleep(400 * time.Millisecond)
	assert.Equal(t, stopped, atomic.LoadInt32(&exitTimerTick))
}

// TestExitReregister covers "重复注册": re-registering the same actor id after
// an exit must not be affected by leftovers of the previous incarnation
// (tombstone, address-book records, closed channels).
func TestExitReregister(t *testing.T) {
	nod := buildExitTestNode("test-exit-reregister")
	defer exitNode(nod)

	_, err := nod.System().Loader("mockexit").WithID("exit-re").Register(context.TODO())
	assert.Nil(t, err)

	m1 := msg.NewBuilder(context.TODO()).Build()
	err = nod.System().Call("exit-re", "mockexit", "ping", m1)
	assert.Nil(t, err)
	assert.Equal(t, "pong", msg.GetResCustomField[string](m1, "pong"))

	err = nod.System().Unregister("exit-re", "mockexit")
	assert.Nil(t, err)

	// Unregistering again is a no-op and must not panic or fail.
	err = nod.System().Unregister("exit-re", "mockexit")
	assert.Nil(t, err)

	// Re-register the same id: must succeed and serve traffic.
	_, err = nod.System().Loader("mockexit").WithID("exit-re").Register(context.TODO())
	assert.Nil(t, err)

	m2 := msg.NewBuilder(context.TODO()).Build()
	err = nod.System().Call("exit-re", "mockexit", "ping", m2)
	assert.Nil(t, err)
	assert.False(t, errors.Is(err, core.ErrActorExited))
	assert.Equal(t, "pong", msg.GetResCustomField[string](m2, "pong"))
}

// TestExitQueuedMessagesGetDeterministicError covers the force-close path:
// messages still queued when the drain window expires are completed with
// core.ErrActorExited (observable through the message wrapper) instead of
// being silently dropped or hanging their callers.
func TestExitQueuedMessagesGetDeterministicError(t *testing.T) {
	nod := buildExitTestNode("test-exit-drain")
	defer exitNode(nod)

	_, err := nod.System().Loader("mockexit").WithID("exit-drain").Register(context.TODO())
	assert.Nil(t, err)

	// Queue 5 messages of 3s each (15s of work > 10s drain window).
	wrappers := make([]*msg.Wrapper, 0, 5)
	for i := 0; i < 5; i++ {
		m := msg.NewBuilder(context.TODO()).WithReqCustomFields(
			msg.Attr{Key: "sleepMs", Value: 3000},
		).Build()
		wrappers = append(wrappers, m)
		err = nod.System().Send("exit-drain", "mockexit", "slow", m)
		assert.Nil(t, err)
	}

	start := time.Now()
	err = nod.System().Unregister("exit-drain", "mockexit")
	assert.Nil(t, err)

	// Exit is bounded by the drain window, not by the 15s of queued work.
	assert.Less(t, time.Since(start), 15*time.Second)

	// Every accepted message must reach a deterministic state: the message's
	// WaitGroup is released exactly once, either by normal processing or by
	// the exit drain. Waiting on it also synchronizes with the Err write.
	for _, m := range wrappers {
		done := make(chan struct{})
		go func(m *msg.Wrapper) {
			m.GetWg().Wait()
			close(done)
		}(m)
		select {
		case <-done:
		case <-time.After(20 * time.Second):
			t.Fatal("queued message did not reach a deterministic state")
		}
	}

	// At least one queued message was deterministically failed at the
	// boundary instead of being processed (15s of work > 10s drain window).
	drained := 0
	for _, m := range wrappers {
		if errors.Is(m.Err, core.ErrActorExited) {
			drained++
		}
	}
	assert.True(t, drained >= 1, "expected at least one queued message to fail with ErrActorExited")
}