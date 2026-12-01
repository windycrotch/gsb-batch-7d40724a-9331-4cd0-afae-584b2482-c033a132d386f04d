package network

import (
	"bytes"
	"net"
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

type WebsocketConnSet map[*websocket.Conn]struct{}

// WSConn wraps a gorilla websocket connection.
//
// All writes are serialized by the embedded mutex in addition to the agent's
// single writer goroutine: gorilla/websocket permits only one concurrent
// writer, and the gateway routes every frame (responses and pushes alike)
// through its write loop. A per-write deadline keeps a stalled peer from
// blocking the writer forever; closing the underlying connection also
// unblocks an in-flight write.
type WSConn struct {
	sync.Mutex
	conn         *websocket.Conn
	writeTimeout time.Duration
}

func newWSConn(conn *websocket.Conn, pendingWriteNum int, maxMsgLen uint32) *WSConn {
	wsConn := new(WSConn)
	wsConn.conn = conn
	return wsConn
}

// SetWriteTimeout bounds every WriteMessage. A non-positive duration means
// no write deadline (legacy behavior).
func (wsConn *WSConn) SetWriteTimeout(d time.Duration) {
	wsConn.Lock()
	wsConn.writeTimeout = d
	wsConn.Unlock()
}

func (wsConn *WSConn) Close() {
	wsConn.Lock()
	defer wsConn.Unlock()
	if tcpConn, ok := wsConn.conn.UnderlyingConn().(*net.TCPConn); ok {
		// RST instead of a graceful FIN so a blocked peer/reader wakes up.
		_ = tcpConn.SetLinger(0)
	}
	_ = wsConn.conn.Close()
}

func (wsConn *WSConn) LocalAddr() net.Addr {
	return wsConn.conn.LocalAddr()
}

func (wsConn *WSConn) RemoteAddr() net.Addr {
	return wsConn.conn.RemoteAddr()
}

func (wsConn *WSConn) Read(buffer []byte) (int, error) {
	return 0, nil
}

// goroutine not safe by the Conn contract; the agent's read loop is the sole
// caller.
func (wsConn *WSConn) ReadMsg(buf *bytes.Buffer) error {
	messageType, r, err := wsConn.conn.NextReader()
	_ = messageType
	if err != nil {
		return err
	}
	_, err = buf.ReadFrom(r)
	return err
}

// WriteMessage is safe for concurrent callers at the wrapper level; the agent
// additionally funnels all writes through one goroutine so frames are never
// interleaved or overwritten.
func (wsConn *WSConn) WriteMessage(buf []byte) error {
	wsConn.Lock()
	defer wsConn.Unlock()

	if wsConn.writeTimeout > 0 {
		_ = wsConn.conn.SetWriteDeadline(time.Now().Add(wsConn.writeTimeout))
		// Clear the deadline after the write so later reads/closes are not
		// affected by a stale deadline.
		defer func() { _ = wsConn.conn.SetWriteDeadline(time.Time{}) }()
	}
	return wsConn.conn.WriteMessage(websocket.BinaryMessage, buf)
}
