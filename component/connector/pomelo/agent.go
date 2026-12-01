package pomelo

import (
	"net"
	"reflect"
	"sync"
	"sync/atomic"

	"github.com/kudoochui/kudos/component/connector"
	"github.com/kudoochui/kudos/log"
	"github.com/kudoochui/kudos/network"
	"github.com/kudoochui/kudos/protocol"
	"github.com/kudoochui/kudos/protocol/pomelo/message"
	"github.com/kudoochui/kudos/protocol/pomelo/pkg"
	"github.com/kudoochui/kudos/rpc"
	"github.com/kudoochui/kudos/rpcx/client"
	"github.com/kudoochui/kudos/service/codecService"
)

// agentState values for agent.state (atomic).
const (
	agentStateActive  int32 = 0
	agentStateClosing int32 = 1
	agentStateClosed  int32 = 2
)

// agent is one accepted WebSocket connection speaking the pomelo protocol.
//
// Concurrency model:
//   - The ServeHTTP goroutine runs Run's read loop and invokes agentHandler.
//   - Exactly one writer goroutine (writeLoop) is the sole caller of
//     conn.WriteMessage. Backend responses arrive on chanRet and are consumed
//     by that same loop; handshake/heartbeat/push/kick/error frames arrive on
//     writeChan. Both channels therefore share one write exit and frames can
//     never be interleaved or overwritten.
//   - Teardown is idempotent (closeOnce/cleanupOnce): heartbeat timeout,
//     client disconnect and server shutdown may race; the session is removed
//     from the SessionMap exactly once and the counter never goes negative.
type agent struct {
	conn      network.Conn
	connector *Connector
	session   *rpc.Session
	userData  interface{}

	agentHandler *agentHandler

	// chanRet receives completed backend Calls for this connection.
	chanRet chan *client.Call
	// writeChan is the single outbound frame queue. It is never closed;
	// producers stop sending by selecting on done.
	writeChan chan *[]byte

	// done is closed once when the agent begins tearing down.
	done      chan struct{}
	closeOnce sync.Once
	// cleanupOnce guards the SessionMap removal and the disconnect callback.
	cleanupOnce sync.Once

	state int32 // atomic: agentState*

	// watchdog enforces heartbeat idle timeout = interval * factor.
	watchdog *connector.Watchdog

	// callWG tracks forwarded requests whose result has not yet been
	// consumed by writeLoop. Used by the bounded shutdown drain.
	callWG sync.WaitGroup
	// writeWG tracks the writer goroutine.
	writeWG sync.WaitGroup
}

func NewAgent(conn network.Conn, c *Connector) *agent {
	a := &agent{
		conn:      conn,
		connector: c,
		session:   rpc.NewSession(c.nodeId),
		userData:  nil,
		chanRet:   make(chan *client.Call, 100),
		writeChan: make(chan *[]byte, 100),
		done:      make(chan struct{}),
	}
	a.watchdog = connector.NewWatchdog(c.opts.HeartbeatIdleTimeout(), a.onHeartbeatTimeout)
	a.agentHandler = NewAgentHandler(a)
	return a
}

// Run runs the read loop on the calling (ServeHTTP) goroutine and owns the
// lifetime of the connection. It returns after the read side ends and the
// writer goroutine has exited; the network layer then calls OnClose.
func (a *agent) Run() {
	a.writeWG.Add(1)
	go a.writeLoop()

	for {
		buffer := protocol.GetPoolMsg()
		err := a.conn.ReadMsg(buffer)
		if err != nil {
			log.Debug("read message: %v", err)
			protocol.FreePoolMsg(buffer)
			break
		}

		a.agentHandler.Handle(buffer)
		buffer.Reset()
		protocol.FreePoolMsg(buffer)
	}

	// Read loop ended: peer disconnected, heartbeat timer fired, or the
	// server closed the socket during shutdown. Begin idempotent teardown.
	a.beginClose()
	a.writeWG.Wait()
}

// writeLoop is the single write exit for this connection.
func (a *agent) writeLoop() {
	defer a.writeWG.Done()

	for {
		select {
		case <-a.done:
			return
		case ri := <-a.chanRet:
			a.handleCallResult(ri)
		case b := <-a.writeChan:
			if b == nil {
				return
			}
			a.writeFrame(b)
		}
	}
}

// handleCallResult processes a backend response. It runs on the writer
// goroutine, so encoding and writing the response is serialized with every
// push/handshake/heartbeat frame. The callWG counter is released only after
// the result has been written (or deliberately dropped), which is what makes
// the shutdown drain wait for responses to actually leave the gateway.
func (a *agent) handleCallResult(ri *client.Call) {
	defer a.callWG.Done()

	// Late backend response after the connection is gone: drop it instead of
	// writing to a closed socket.
	if atomic.LoadInt32(&a.state) != agentStateActive {
		log.Debug("drop late backend response for closed session %d", a.session.GetSessionId())
		return
	}
	if ri == nil {
		return
	}
	if ri.Error != nil {
		log.Error("failed to call backend: %v", ri.Error)
		return
	}
	args, ok := ri.Args.(*rpc.Args)
	if !ok || args == nil {
		log.Error("unexpected backend call args type %T", ri.Args)
		return
	}
	if a.connector.handlerFilter != nil {
		a.connector.handlerFilter.After(ri.ServicePath+"."+ri.ServiceMethod, ri)
	}

	a.writeResponseNow(args.MsgId, ri.Reply)
}

// writeFrame is the only place that writes bytes to the connection. It runs
// solely on the writer goroutine. The frame buffer is returned to the pool
// after the write.
func (a *agent) writeFrame(b *[]byte) {
	if b == nil {
		return
	}
	err := a.conn.WriteMessage(*b)
	protocol.FreePoolBuffer(b)
	if err != nil {
		log.Error("ws write message: %s", err.Error())
		// The connection is unusable; this drives the same idempotent
		// teardown as a read failure / timeout / shutdown.
		a.beginClose()
	}
}

// Write enqueues a pre-encoded frame onto the shared write exit. The channel
// is never closed, and the select on done guarantees that a producer never
// panics on a closed channel or blocks forever when the agent is tearing
// down. Ownership of data transfers to the writer (or is released here on
// shutdown).
func (a *agent) Write(data *[]byte) {
	if data == nil {
		return
	}
	select {
	case a.writeChan <- data:
	case <-a.done:
		protocol.FreePoolBuffer(data)
	}
}

// OnClose performs the one-time session-table cleanup and disconnect
// notification. It is called by the network layer after Run returns and is
// also invoked by Connector shutdown; repeated calls are no-ops.
func (a *agent) OnClose() {
	a.cleanupOnce.Do(func() {
		a.watchdog.Stop()
		if a.connector.connection != nil {
			a.connector.connection.OnDisconnect(a.session)
		}
		// Idempotent: only the effective deletion decrements the counter.
		a.connector.sessions.Unregister(a)
		atomic.StoreInt32(&a.state, agentStateClosed)
		log.Info("session %d removed (remote=%s), session count=%d",
			a.session.GetSessionId(), a.RemoteAddr(), a.connector.sessions.GetSessionCount())
	})
}

// Close requests connection teardown (client kick, heartbeat timeout, remote
// kick). Safe to call multiple times and from any goroutine.
func (a *agent) Close() {
	a.beginClose()
}

func (a *agent) beginClose() {
	a.closeOnce.Do(func() {
		atomic.StoreInt32(&a.state, agentStateClosing)
		a.watchdog.Stop()
		close(a.done)
		// Closing the underlying connection unblocks the read loop and any
		// in-flight write (the wrapper additionally bounds writes by deadline).
		a.conn.Close()
	})
}

// renewHeartbeat resets the heartbeat idle timeout after a heartbeat or
// handshake-ack.
func (a *agent) renewHeartbeat() {
	a.watchdog.Reset()
}

func (a *agent) onHeartbeatTimeout() {
	log.Info("heartbeat idle timeout (interval*factor=%v) for session %d, closing connection",
		a.connector.opts.HeartbeatIdleTimeout(), a.session.GetSessionId())
	a.Close()
}

// writeResponseNow encodes a backend reply and writes it immediately through
// the shared write exit. Caller must be the writer goroutine. The original
// request message id (args.MsgId) is encoded into the response so the client
// can match it.
func (a *agent) writeResponseNow(msgId int, msg interface{}) {
	codecService := codecService.GetCodecService()
	if codecService == nil {
		log.Error("codec service is nil; cannot write response for msgId=%d", msgId)
		return
	}
	data, err := codecService.Marshal(msg)
	if err != nil {
		log.Error("marshal message %v error: %v", reflect.TypeOf(msg), err)
		return
	}
	msgBuf := message.Encode(msgId, message.TYPE_RESPONSE, 0, data)
	frame := pkg.Encode(pkg.TYPE_DATA, msgBuf)
	a.writeFrame(frame)
}

// WriteResponse encodes a reply from a non-writer goroutine (e.g. the read
// loop's route/customer-route error path) and enqueues the frame on the same
// write exit used by responses and pushes.
func (a *agent) WriteResponse(msgId int, msg interface{}) {
	codecService := codecService.GetCodecService()
	if codecService == nil {
		log.Error("codec service is nil; cannot write response for msgId=%d", msgId)
		return
	}
	data, err := codecService.Marshal(msg)
	if err != nil {
		log.Error("marshal message %v error: %v", reflect.TypeOf(msg), err)
		return
	}
	msgBuf := message.Encode(msgId, message.TYPE_RESPONSE, 0, data)
	frame := pkg.Encode(pkg.TYPE_DATA, msgBuf)
	a.Write(frame)
}

func (a *agent) LocalAddr() net.Addr {
	return a.conn.LocalAddr()
}

func (a *agent) RemoteAddr() net.Addr {
	return a.conn.RemoteAddr()
}

func (a *agent) UserData() interface{} {
	return a.userData
}

func (a *agent) SetUserData(data interface{}) {
	a.userData = data
}

func (a *agent) GetSession() *rpc.Session {
	return a.session
}

// PushMessage encodes a server push (msg id 0, TYPE_PUSH) and enqueues it on
// the shared write exit.
func (a *agent) PushMessage(routeId uint32, data []byte) {
	buffer := message.Encode(0, message.TYPE_PUSH, uint16(routeId), data)
	a.Write(pkg.Encode(pkg.TYPE_DATA, buffer))
}

func (a *agent) KickMessage(reason string) {
	ret := map[string]string{
		"reason": reason,
	}
	buffer, _ := codecService.GetCodecService().Marshal(ret)
	a.Write(pkg.Encode(pkg.TYPE_KICK, buffer))
}

// Compile-time assertion that agent implements the connector.Agent interface.
var _ connector.Agent = (*agent)(nil)
var _ network.Agent = (*agent)(nil)
