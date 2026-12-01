package main

import (
	"sync"
	"sync/atomic"
	"time"

	"github.com/kudoochui/kudos/rpc"
	"github.com/kudoochui/kudos/rpcx/client"
)

// DemoReq / DemoReply are the registered backend message types for the
// "game.echo.Echo" route.
type DemoReq struct {
	Text string `json:"text"`
}

type DemoReply struct {
	Code int    `json:"code"`
	Text string `json:"text"`
}

// scriptedForwarder is an in-process stand-in for the backend RPC chain. It
// implements pomelo.RequestForwarder so the REAL connector/agent/handler
// code is exercised; only the network hop to a backend service is replaced.
//
// Behavior knobs:
//   - delay:      latency before the result is delivered;
//   - gate:       if non-nil, delivery blocks until the gate channel is closed
//     (used to simulate an in-flight request that outlives a
//     disconnect / a shutdown drain budget);
//   - started:    closed once the first Go dispatch enters the fake backend.
type scriptedForwarder struct {
	delay   time.Duration
	gate    <-chan struct{}
	started chan struct{}

	startOnce sync.Once
	calls     int32
}

func newScriptedForwarder(delay time.Duration, gate <-chan struct{}) *scriptedForwarder {
	return &scriptedForwarder{
		delay:   delay,
		gate:    gate,
		started: make(chan struct{}),
	}
}

func (f *scriptedForwarder) Go(nodeName, servicePath, serviceName string, session *rpc.Session,
	args *rpc.Args, reply interface{}, ret chan *client.Call) error {

	atomic.AddInt32(&f.calls, 1)
	f.startOnce.Do(func() { close(f.started) })

	go func() {
		if f.delay > 0 {
			time.Sleep(f.delay)
		}
		if f.gate != nil {
			select {
			case <-f.gate:
			case <-time.After(15 * time.Second):
			}
		}

		// Fill the reflect-allocated reply the agent handed us, exactly like
		// a real rpcx backend would.
		reqText, _ := args.MsgReq.([]byte)
		if out, ok := reply.(*DemoReply); ok {
			out.Code = 0
			out.Text = "echo:" + string(reqText)
		}

		call := &client.Call{
			ServicePath:   servicePath + "." + serviceName,
			ServiceMethod: serviceName,
			Args:          args,
			Reply:         reply,
		}
		// Mirror rpcx Call.done: the done channel is buffered; a late result
		// after the agent's writer loop exited must never block the backend
		// callback goroutine.
		select {
		case ret <- call:
		default:
		}
	}()
	return nil
}

func (f *scriptedForwarder) CallCount() int32 {
	return atomic.LoadInt32(&f.calls)
}
