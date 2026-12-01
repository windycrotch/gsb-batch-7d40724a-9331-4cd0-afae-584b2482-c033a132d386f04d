package actor

import (
	"context"
	"fmt"
	"reflect"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pojol/braid/core"
	"github.com/pojol/braid/core/node"
	"github.com/pojol/braid/lib/log"
	"github.com/pojol/braid/lib/mpsc"
	"github.com/pojol/braid/lib/pubsub"
	"github.com/pojol/braid/router/msg"
)

type RecoveryFunc func(interface{})
type EventHandler func(*msg.Wrapper) error

type systemKey struct{}
type actorKey struct{}

// Runtime exit states (a.closed):
//   0 - running: messages, reentrant calls and timers are accepted
//   1 - exiting: new external messages/reentrant calls are rejected, timers are
//       stopped; accepted work is being drained
//   2 - closed: the update loop has drained the queues and returned; any late
//       completion is resolved inline instead of being queued
const (
	actorStateRunning int32 = iota
	actorStateExiting
	actorStateClosed
)

// exitDrainTimeout bounds how long Exit waits for accepted work (queued
// messages + in-flight reentrant calls) to finish before forcing completion.
const exitDrainTimeout = 10 * time.Second

type Runtime struct {
	Id           string
	Ty           string
	Sys          core.ISystem
	q            *mpsc.Queue
	reenterQueue *mpsc.Queue
	closed       int32
	closeCh      chan struct{}
	shutdownCh   chan struct{}
	chains       map[string]core.IChain
	recovery     RecoveryFunc

	timerMu sync.Mutex // guards timers
	timers  map[core.ITimer]struct{}

	timerChan chan core.ITimer
	//timerWg   sync.WaitGroup // 用于等待所有 timer goroutine 退出

	pendingMu      sync.Mutex // guards pendingReenter
	pendingReenter map[*Future]struct{}

	actorCtx *actorContext
}

func (a *Runtime) Type() string {
	return a.Ty
}

func (a *Runtime) ID() string {
	return a.Id
}

func (a *Runtime) Init(ctx context.Context) {
	a.q = mpsc.New()
	a.reenterQueue = mpsc.New()
	atomic.StoreInt32(&a.closed, actorStateRunning) // 初始化closed状态为0（未关闭）
	a.closeCh = make(chan struct{})
	a.shutdownCh = make(chan struct{})
	a.chains = make(map[string]core.IChain)
	a.recovery = defaultRecovery
	a.actorCtx = &actorContext{
		ctx: ctx,
	}

	a.actorCtx.ctx = context.WithValue(a.actorCtx.ctx, systemKey{}, a.Sys)
	a.actorCtx.ctx = context.WithValue(a.actorCtx.ctx, actorKey{}, a)

	a.timers = make(map[core.ITimer]struct{})
	a.timerChan = make(chan core.ITimer, 1024)
	a.pendingReenter = make(map[*Future]struct{})

	go a.update()
}

func defaultRecovery(r interface{}) {
	log.WarnF("[braid.actor] Recovered from panic: %v\nStack trace:\n%s\n", r, debug.Stack())
}

func (a *Runtime) Context() core.ActorContext {
	return a.actorCtx
}

func (a *Runtime) OnEvent(ev string, chainFunc func(ctx core.ActorContext) core.IChain) error {
	if _, exists := a.chains[ev]; exists {
		return fmt.Errorf("actor: repeat register event %v", ev)
	}
	a.chains[ev] = chainFunc(a.actorCtx)
	return nil
}

// OnTimer register timer
//
//	dueTime: Delay time before starting the timer (in milliseconds). If 0, starts immediately
//	interval: Time interval between executions (in milliseconds). If 0, executes only once
//	f: Callback function
//	args: Arguments for the callback function
func (a *Runtime) OnTimer(dueTime int64, interval int64, f func(interface{}) error, args interface{}) core.ITimer {
	info := NewTimerInfo(
		time.Duration(dueTime)*time.Millisecond,
		time.Duration(interval)*time.Millisecond,
		f, args)

	a.timerMu.Lock()
	a.timers[info] = struct{}{}
	a.timerMu.Unlock()

	go func() {
		// fire pushes one tick to the update loop; returns false when the actor
		// is shutting down (no business callback may cross the exit boundary)
		fire := func() bool {
			select {
			case a.timerChan <- info:
				return true
			case <-a.shutdownCh:
				return false
			}
		}

		// 如果 dueTime 大于 0，使用 dueTime 进行第一次触发
		if info.dueTime > 0 {
			select {
			case <-time.After(info.dueTime):
			case <-a.shutdownCh:
				return
			}
			if !fire() {
				return
			}
		}

		// interval <= 0 means a one-shot timer; never build a ticker with a
		// non-positive interval (time.NewTicker panics)
		if info.interval <= 0 {
			if info.dueTime <= 0 {
				fire() // immediate one-shot
			}
			return
		}

		// The ticker starts only after the optional dueTime fire, preserving
		// the original trigger cadence. Guarded by info.mu because Stop/Reset
		// access the ticker from other goroutines.
		info.mu.Lock()
		info.ticker = time.NewTicker(info.interval)
		info.mu.Unlock()

		for {
			select {
			case <-info.ticker.C:
				if !fire() {
					return
				}
			case <-a.shutdownCh:
				return
			}
		}
	}()

	return info
}

func (a *Runtime) CancelTimer(t core.ITimer) {
	if t == nil {
		return
	}

	log.InfoF("[braid.timer] %v timer cancel", a.Id)

	t.Stop()

	a.timerMu.Lock()
	delete(a.timers, t)
	a.timerMu.Unlock()
}

// stopAllTimers stops every registered timer. Called at the beginning of Exit
// so that no timer business callback can fire after the exit boundary.
func (a *Runtime) stopAllTimers() {
	a.timerMu.Lock()
	timers := make([]core.ITimer, 0, len(a.timers))
	for t := range a.timers {
		timers = append(timers, t)
	}
	a.timers = make(map[core.ITimer]struct{})
	a.timerMu.Unlock()

	for _, t := range timers {
		t.Stop()
	}
}

// Sub subscribes to a message
//
//	If this is the first subscription to this topic, opts will take effect (you can set some options for the topic, such as ttl)
//	topic: A subject that contains a group of channels (e.g., if topic = offline messages, channel = actorId, then each actor can get its own offline messages in this topic)
//	channel: Represents different categories within a topic
//	callback: Callback function for successful subscription
func (a *Runtime) Sub(topic string, channel string, callback func(ctx core.ActorContext) core.IChain, opts ...pubsub.TopicOption) error {

	ch, err := a.Sys.Sub(topic, channel, opts...)
	if err != nil {
		return fmt.Errorf("failed to subscribe to topic %s: %w", topic, err)
	}

	ch.Arrived(a.q)

	a.OnEvent(channel, callback)

	return nil
}

func (a *Runtime) Call(idOrSymbol, actorType, event string, mw *msg.Wrapper) error {

	if mw.Req.Header.OrgActorID == "" { // Only record the original sender
		mw.Req.Header.OrgActorID = a.Id
		mw.Req.Header.OrgActorType = a.Ty
	}

	// Updated to the latest value on each call
	mw.Req.Header.PrevActorType = a.Ty

	return a.Sys.Call(idOrSymbol, actorType, event, mw)
}

func (a *Runtime) Received(mw *msg.Wrapper) error {

	if mw.Req.Header.OrgActorID != "" {
		if mw.Req.Header.OrgActorID == a.Id {
			return node.ErrSelfCall
		}
	}

	if atomic.LoadInt32(&a.closed) != actorStateRunning {
		// Actor已关闭，不处理消息，也不增加计数器
		log.WarnF("actor %v is exiting, message %v will be rejected", a.Id, mw.Req.Header.Event)
		return fmt.Errorf("%w: actor %v rejects event %v", core.ErrActorExiting, a.Id, mw.Req.Header.Event)
	}

	mw.GetWg().Add(1)
	a.q.Push(mw)

	return nil
}

func (a *Runtime) ReenterCall(idOrSymbol, actorType, event string, rmw *msg.Wrapper) core.IFuture {
	if rmw.Req.Header.OrgActorID == "" {
		rmw.Req.Header.OrgActorID = a.Id
		rmw.Req.Header.OrgActorType = a.Ty
	}
	rmw.Req.Header.PrevActorType = a.Ty

	reenterFuture := NewFuture()

	// From the exit boundary on, no new reentrant call is accepted; the caller
	// gets an immediately completed, recognizable error instead of a hang.
	if atomic.LoadInt32(&a.closed) != actorStateRunning {
		reenterFuture.Complete(&msg.Wrapper{
			Ctx: rmw.Ctx,
			Err: fmt.Errorf("%w: actor %v rejects reenter call %v.%v", core.ErrActorExiting, a.Id, actorType, event),
		})
		return reenterFuture
	}

	// Track the future so Exit can force-complete it if it outlives the drain
	// grace period. The future untracks itself on any completion.
	a.trackReenter(reenterFuture)
	reenterFuture.Then(func(*msg.Wrapper) { a.untrackReenter(reenterFuture) })

	callFuture := NewFuture()

	deadline, ok := rmw.Ctx.Deadline()
	var timeout time.Duration
	if ok {
		timeout = time.Until(deadline)
	} else {
		timeout = 30 * time.Second
	}

	ctx, cancel := context.WithTimeout(context.Background(), timeout)

	go func() {
		select {
		case <-rmw.Ctx.Done():
			log.WarnF("[ReenterCall] Context canceled: %v", rmw.Ctx.Err())
			cancel()

			errWrapper := &msg.Wrapper{
				Ctx: rmw.Ctx,
				Err: rmw.Ctx.Err(),
			}

			reenterFuture.Complete(errWrapper)
		case <-ctx.Done():
			// Internal timeout: bound the wait even if the caller's context has
			// no deadline. On the normal path cancel() runs only after
			// callFuture completes, so a successful call never lands here.
			if !callFuture.IsCompleted() {
				reenterFuture.Complete(&msg.Wrapper{
					Ctx: rmw.Ctx,
					Err: fmt.Errorf("reenter call to %v.%v timed out: %w", actorType, event, ctx.Err()),
				})
			}
		case <-callFuture.done:
		}
	}()

	go func() {
		defer cancel()
		log.InfoF("[ReenterCall] Starting call to %s.%s", actorType, event)

		swappedWrapper := msg.Swap(rmw)
		//swappedWrapper.Ctx = ctx

		err := a.Sys.Call(idOrSymbol, actorType, event, swappedWrapper)
		if err != nil {
			callFuture.Complete(&msg.Wrapper{
				Ctx: ctx,
				Err: err,
			})
			return
		}

		callFuture.Complete(swappedWrapper)
	}()

	// 设置回调，将处理放入重入队列
	callFuture.Then(func(ret *msg.Wrapper) {

		reenterMsg := &reenterMessage{
			action: func(mw *msg.Wrapper) error {

				// Already resolved (caller ctx canceled, internal timeout, or
				// exit force-completion): a late response must not mutate the
				// caller's wrapper anymore — user Then callbacks may be
				// reading it concurrently.
				if reenterFuture.IsCompleted() {
					return nil
				}

				defer func() {
					if r := recover(); r != nil {
						log.ErrorF("panic in ReenterCall: %v", r)
						rmw.Err = fmt.Errorf("panic in ReenterCall: %v", r)
						reenterFuture.Complete(rmw)
					}
				}()

				if mw.Err != nil {
					rmw.Err = mw.Err
					reenterFuture.Complete(rmw)
					return mw.Err
				}

				rmw.Res = mw.Res
				reenterFuture.Complete(rmw)
				return nil
			},
			msg: ret,
		}

		if atomic.LoadInt32(&a.closed) == actorStateClosed {
			// The update loop is gone; resolve inline so the future still
			// reaches a deterministic state instead of hanging in the queue.
			reenterMsg.action(ret)
			return
		}

		a.reenterQueue.Push(reenterMsg)
	})

	return reenterFuture
}

func (a *Runtime) trackReenter(f *Future) {
	a.pendingMu.Lock()
	a.pendingReenter[f] = struct{}{}
	a.pendingMu.Unlock()
}

func (a *Runtime) untrackReenter(f *Future) {
	a.pendingMu.Lock()
	delete(a.pendingReenter, f)
	a.pendingMu.Unlock()
}

func (a *Runtime) reenterPendingCount() int {
	a.pendingMu.Lock()
	defer a.pendingMu.Unlock()
	return len(a.pendingReenter)
}

// failPendingReenters force-completes every reentrant future still in flight
// with a recognizable error. Called once the update loop has stopped, so no
// caller can remain blocked on a future that will never be resolved.
func (a *Runtime) failPendingReenters() {
	a.pendingMu.Lock()
	pending := make([]*Future, 0, len(a.pendingReenter))
	for f := range a.pendingReenter {
		pending = append(pending, f)
	}
	a.pendingMu.Unlock()

	for _, f := range pending {
		f.Complete(&msg.Wrapper{
			Ctx: context.Background(),
			Err: fmt.Errorf("%w: actor %v exited with reenter call in flight", core.ErrActorExited, a.Id),
		})
	}
}

// drainQueues is invoked by the update loop right before it returns, while it
// is still the only consumer of the queues. Queued messages are completed with
// a deterministic error so blocked callers unblock; queued reenter completions
// are executed so their futures resolve.
func (a *Runtime) drainQueues() {
	for {
		m := a.q.Pop()
		if m == nil {
			break
		}
		if mw, ok := m.(*msg.Wrapper); ok {
			mw.Err = fmt.Errorf("%w: actor %v discarded queued event %v", core.ErrActorExited, a.Id, mw.Req.Header.Event)
			mw.GetWg().Done()
		}
	}
	for {
		m := a.reenterQueue.Pop()
		if m == nil {
			break
		}
		if rm, ok := m.(*reenterMessage); ok {
			rm.action(rm.msg.(*msg.Wrapper))
		}
	}
}

// checkClose waits (bounded by exitDrainTimeout) for accepted work to drain:
// queued messages, queued reenter completions and in-flight reentrant calls.
// It is started by Exit at the exit boundary — not by the update loop, which
// may be busy inside a long handler — so the drain window is measured from
// the moment the exit begins.
func (a *Runtime) checkClose() {
	timeout := time.After(exitDrainTimeout)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	// Count() is atomic and safe to poll from here; Empty()/Pop() are
	// single-consumer only and must stay in the update goroutine.
	for a.q.Count() > 0 || a.reenterQueue.Count() > 0 || a.reenterPendingCount() > 0 {
		select {
		case <-timeout:
			log.WarnF("[braid.actor] %s force close due to timeout waiting for queue to empty remaining %v pending reenter %v", a.Id, a.q.Count(), a.reenterPendingCount())
			goto ForceClose
		case <-ticker.C:
			continue
		}
	}

ForceClose:
	if atomic.CompareAndSwapInt32(&a.closed, actorStateExiting, actorStateClosed) {
		log.InfoF("[braid.actor] %s closing channel", a.Id)
		close(a.closeCh)
	}
}

func (a *Runtime) update() {
	for {
		// Give the closed signal priority: select picks randomly among ready
		// cases, so without this a busy queue could postpone (or starve) the
		// exit boundary indefinitely.
		select {
		case <-a.closeCh:
			log.DebugF("[braid.actor] %s exiting closed", a.Id)
			a.drainQueues()
			return
		default:
		}

		select {
		case timerInfo := <-a.timerChan:
			if atomic.LoadInt32(&a.closed) != actorStateRunning {
				continue
			}
			if !timerInfo.IsActive() {
				continue // cancelled before the queued tick was consumed
			}
			func() {
				defer func() {
					if r := recover(); r != nil {
						a.recovery(r)
					}
				}()

				if err := timerInfo.Execute(); err != nil {
					log.WarnF("actor %v timer callback error: %v", a.Id, err)
				}
			}()
		case <-a.q.C:
			msgInterface := a.q.Pop()

			mw, ok := msgInterface.(*msg.Wrapper)
			if !ok {
				log.WarnF("actor %v received non-Message type %v", a.Id, reflect.TypeOf(msgInterface))
				continue
			}

			func() {
				defer func() {
					if r := recover(); r != nil {
						a.recovery(r)
					}

					mw.GetWg().Done()
				}()

				if chain, ok := a.chains[mw.Req.Header.Event]; ok {
					err := chain.Execute(mw)
					if err != nil {
						log.WarnF("actor %v event %v execute err %v", a.Id, mw.Req.Header.Event, err)
					}
				} else {
					log.WarnF("actor %v No handlers for message type: %s", a.Id, mw.Req.Header.Event)
				}
			}()

		case <-a.reenterQueue.C:
			reenterMsgInterface := a.reenterQueue.Pop()
			if reenterMsg, ok := reenterMsgInterface.(*reenterMessage); ok {
				reenterMsg.action(reenterMsg.msg.(*msg.Wrapper))
			}

		case <-a.closeCh:
			log.DebugF("[braid.actor] %s exiting closed", a.Id)
			a.drainQueues()
			return
		}
	}
}

// Exit transitions the actor through a well-defined exit boundary:
//
//  1. the actor stops accepting new external messages and reentrant calls
//     (they fail fast with core.ErrActorExiting);
//  2. all timers are stopped, so no business callback fires after this point;
//  3. accepted messages and in-flight reentrant calls are drained within
//     exitDrainTimeout — completed normally when possible, otherwise
//     force-completed with core.ErrActorExited.
//
// Exit is idempotent: concurrent or repeated calls block until the first
// exit completes and then return.
func (a *Runtime) Exit() {
	if !atomic.CompareAndSwapInt32(&a.closed, actorStateRunning, actorStateExiting) {
		// Another Exit is in progress (or done); wait for the boundary.
		// Note: Exit waits for the queues to drain (closeCh), not for the
		// update loop to return, so an actor can safely unregister itself
		// from inside its own handler without deadlocking.
		<-a.closeCh
		return
	}

	log.DebugF("[braid.actor] %s exiting state %v remaining msg %v", a.Id, atomic.LoadInt32(&a.closed), a.q.Count())

	// Stop timers first: no business callback may fire after the exit begins.
	a.stopAllTimers()

	close(a.shutdownCh) // 通知 timer goroutine 退出
	go a.checkClose()   // 从退出边界开始计算排空窗口
	<-a.closeCh         // 等待队列排空（有界：exitDrainTimeout 后强制关闭）

	// Any reentrant call that outlived the drain window gets a deterministic
	// error instead of hanging its caller forever.
	a.failPendingReenters()

	log.InfoF("[braid.actor] %s has exited", a.Id)
}
