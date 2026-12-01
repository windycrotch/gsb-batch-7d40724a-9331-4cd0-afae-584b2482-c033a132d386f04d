package connector

import (
	"github.com/kudoochui/kudos/utils/timer"
	"sync"
	"time"
)

type Timers struct {
	dispatcher         *timer.Dispatcher
	timerDispatcherLen int
	chanJob            chan *TimeJob
	chanStop           chan *timer.Timer
	closed             bool
	lock               sync.RWMutex
}

func NewTimer() *Timers {
	return &Timers{
		timerDispatcherLen: 20,
		dispatcher:         timer.NewDispatcher(20),
		chanJob:            make(chan *TimeJob, 5),
		chanStop:           make(chan *timer.Timer, 20),
	}
}

type TimeJob struct {
	timeout  time.Duration
	cronExpr *timer.CronExpr
	f        func()
}

func (t *Timers) RunTimer(closeSig chan bool) {
	//t.dispatcher = timer.NewDispatcher(t.timerDispatcherLen)

	for {
		select {
		case <-closeSig:
			t.lock.Lock()
			t.closed = true
			t.lock.Unlock()
			return
		case tt := <-t.dispatcher.ChanTimer:
			tt.Cb()
		case job := <-t.chanJob:
			t.work(job)
		case handler := <-t.chanStop:
			handler.Stop()
		}
	}
}
func (t *Timers) work(job *TimeJob) {
	if job.cronExpr != nil {

	} else {

	}
}

func (t *Timers) AfterFunc(d time.Duration, cb func()) *timer.Timer {
	t.lock.RLock()
	if t.closed {
		t.lock.RUnlock()
		return nil
	}
	t.lock.RUnlock()
	return t.dispatcher.AfterFunc(d, cb)
}

func (t *Timers) CronFunc(cronExpr *timer.CronExpr, cb func()) *timer.Cron {
	t.lock.RLock()
	if t.closed {
		t.lock.RUnlock()
		return nil
	}
	t.lock.RUnlock()
	return t.dispatcher.CronFunc(cronExpr, cb)
}

func (t *Timers) ClearTimeout(handler *timer.Timer) {
	if handler == nil {
		return
	}
	t.lock.RLock()
	closed := t.closed
	t.lock.RUnlock()
	if closed {
		// Dispatcher has exited (server shutting down): stop the underlying
		// timer directly instead of sending on a channel nobody drains.
		handler.Stop()
		return
	}
	// Hand the stop request to the single dispatcher goroutine. If its stop
	// queue is full (or the dispatcher is no longer draining), stop the
	// timer inline so callers never block on cleanup.
	select {
	case t.chanStop <- handler:
	default:
		handler.Stop()
	}
}

// Stop marks the timer dispatcher as closed. The RunTimer loop also exits on
// its closeSig; this method is provided for callers that shut the connector
// down without that signal.
func (t *Timers) Stop() {
	t.lock.Lock()
	t.closed = true
	t.lock.Unlock()
}
