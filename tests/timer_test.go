package tests

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pojol/braid/core"
	"github.com/pojol/braid/core/actor"
	"github.com/pojol/braid/core/node"
	"github.com/pojol/braid/tests/mock"
	"github.com/stretchr/testify/assert"
)

type mockTimerActor struct {
	*actor.Runtime
}

func newMockTimerActor(p core.IActorBuilder) core.IActor {
	return &mockTimerActor{
		Runtime: &actor.Runtime{Id: p.GetID(), Ty: p.GetType(), Sys: p.GetSystem()},
	}
}

var tick1 int32
var tick2 int32
var tick3 int32
var tick4 int32
var tick5 int32

func (ta *mockTimerActor) Init(ctx context.Context) {
	ta.Runtime.Init(ctx)

	ta.OnTimer(0, 1000, func(i interface{}) error {
		atomic.AddInt32(&tick1, 1)
		return nil
	}, nil)

	ta.OnTimer(500, 500, func(i interface{}) error {
		atomic.AddInt32(&tick2, 1)
		return nil
	}, nil)

	ta.OnTimer(0, 100, func(i interface{}) error {
		atomic.AddInt32(&tick3, 1)
		return nil
	}, nil)

	ta.OnTimer(1000, 0, func(i interface{}) error {
		atomic.AddInt32(&tick4, 1)
		return nil
	}, nil)

	// atomic.Value gives a happens-before edge between the assignment below
	// and the timer callback reading it from the actor's update goroutine.
	var t atomic.Value
	t.Store(ta.OnTimer(0, 200, func(i interface{}) error {
		atomic.AddInt32(&tick5, 1)

		if atomic.LoadInt32(&tick5) == 5 {
			if timer, ok := t.Load().(core.ITimer); ok {
				ta.CancelTimer(timer)
			}
		}

		return nil
	}, nil))
}

func TestActorTimer1(t *testing.T) {

	factory := mock.BuildActorFactory()
	factory.Constructors["MockTimerActor"] = &core.ActorConstructor{
		ID:                  "MockTimerActor",
		Name:                "MockTimerActor",
		Weight:              20,
		Constructor:         newMockTimerActor,
		NodeUnique:          false,
		GlobalQuantityLimit: 1,
		Dynamic:             false,
		Options:             make(map[string]string),
	}
	loader := mock.BuildDefaultActorLoader(factory)

	nod := node.BuildProcessWithOption(
		core.NodeWithID("test-timer-1"),
		core.NodeWithLoader(loader),
		core.NodeWithFactory(factory),
	)

	nod.Init()
	// Exit the node at test end: stops this actor's timers and clears the
	// addressbook, so later timer tests (GlobalQuantityLimit=1, shared tick
	// counters) are not affected by this actor.
	defer exitNode(nod)
	atomic.StoreInt32(&tick1, 0)

	t.Run("tick1", func(t *testing.T) {
		time.Sleep(time.Second * 5)
		tickcnt := atomic.LoadInt32(&tick1)
		assert.True(t, tickcnt >= int32(4) && tickcnt <= int32(6))
	})
}

func TestActorTimer2(t *testing.T) {

	factory := mock.BuildActorFactory()
	factory.Constructors["MockTimerActor"] = &core.ActorConstructor{
		ID:                  "MockTimerActor",
		Name:                "MockTimerActor",
		Weight:              20,
		Constructor:         newMockTimerActor,
		NodeUnique:          false,
		GlobalQuantityLimit: 1,
		Dynamic:             false,
		Options:             make(map[string]string),
	}
	loader := mock.BuildDefaultActorLoader(factory)

	nod := node.BuildProcessWithOption(
		core.NodeWithID("test-timer-2"),
		core.NodeWithLoader(loader),
		core.NodeWithFactory(factory),
	)

	nod.Init()
	defer exitNode(nod)
	atomic.StoreInt32(&tick2, 0)

	t.Run("tick2", func(t *testing.T) {
		time.Sleep(time.Second * 5)
		tickcnt := atomic.LoadInt32(&tick2)
		targetcnt := int32(5*(1000/500) - 1)
		assert.True(t, tickcnt >= int32(targetcnt-1) && tickcnt <= int32(targetcnt+1))
	})
}

func TestActorTimer3(t *testing.T) {

	factory := mock.BuildActorFactory()
	factory.Constructors["MockTimerActor"] = &core.ActorConstructor{
		ID:                  "MockTimerActor",
		Name:                "MockTimerActor",
		Weight:              20,
		Constructor:         newMockTimerActor,
		NodeUnique:          false,
		GlobalQuantityLimit: 1,
		Dynamic:             false,
		Options:             make(map[string]string),
	}
	loader := mock.BuildDefaultActorLoader(factory)

	nod := node.BuildProcessWithOption(
		core.NodeWithID("test-timer-3"),
		core.NodeWithLoader(loader),
		core.NodeWithFactory(factory),
	)

	nod.Init()
	defer exitNode(nod)
	atomic.StoreInt32(&tick3, 0)

	t.Run("tick3", func(t *testing.T) {
		time.Sleep(time.Second * 5)
		tickcnt := atomic.LoadInt32(&tick3)
		targetcnt := int32(5 * (1000 / 100))
		fmt.Println(tickcnt, targetcnt)
		assert.True(t, tickcnt >= int32(targetcnt-1) && tickcnt <= int32(targetcnt+1))
	})
}

func TestActorTimer4(t *testing.T) {

	factory := mock.BuildActorFactory()
	factory.Constructors["MockTimerActor"] = &core.ActorConstructor{
		ID:                  "MockTimerActor",
		Name:                "MockTimerActor",
		Weight:              20,
		Constructor:         newMockTimerActor,
		NodeUnique:          false,
		GlobalQuantityLimit: 1,
		Dynamic:             false,
		Options:             make(map[string]string),
	}
	loader := mock.BuildDefaultActorLoader(factory)

	nod := node.BuildProcessWithOption(
		core.NodeWithID("test-timer-4"),
		core.NodeWithLoader(loader),
		core.NodeWithFactory(factory),
	)

	nod.Init()
	defer exitNode(nod)
	atomic.StoreInt32(&tick4, 0)

	t.Run("tick4", func(t *testing.T) {
		time.Sleep(time.Second * 3)
		assert.Equal(t, atomic.LoadInt32(&tick4), int32(1))
	})
}

func TestActorTimer5(t *testing.T) {

	factory := mock.BuildActorFactory()
	factory.Constructors["MockTimerActor"] = &core.ActorConstructor{
		ID:                  "MockTimerActor",
		Name:                "MockTimerActor",
		Weight:              20,
		Constructor:         newMockTimerActor,
		NodeUnique:          false,
		GlobalQuantityLimit: 1,
		Dynamic:             false,
		Options:             make(map[string]string),
	}
	loader := mock.BuildDefaultActorLoader(factory)

	nod := node.BuildProcessWithOption(
		core.NodeWithID("test-timer-5"),
		core.NodeWithLoader(loader),
		core.NodeWithFactory(factory),
	)

	nod.Init()
	defer exitNode(nod)
	atomic.StoreInt32(&tick5, 0)

	t.Run("tick5", func(t *testing.T) {
		time.Sleep(time.Second * 3)
		assert.Equal(t, atomic.LoadInt32(&tick5), int32(5))
	})
}
