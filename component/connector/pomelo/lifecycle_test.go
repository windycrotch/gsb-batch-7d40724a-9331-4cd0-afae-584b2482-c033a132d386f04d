package pomelo

import (
	"encoding/json"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/kudoochui/kudos/component"
	"github.com/kudoochui/kudos/component/connector"
	"github.com/kudoochui/kudos/component/proxy"
	"github.com/kudoochui/kudos/protocol/pomelo/message"
	"github.com/kudoochui/kudos/protocol/pomelo/pkg"
	"github.com/kudoochui/kudos/rpc"
	"github.com/kudoochui/kudos/rpcx/client"
	"github.com/kudoochui/kudos/service/msgService"
)

// This file is the in-module, `go test`-runnable form of the end-to-end
// lifecycle verification. The richer narrative demo lives in
// examples/ws-session-demo (its own module with a standalone run script).

type lifecycleReq struct {
	Text string `json:"text"`
}

type lifecycleReply struct {
	Code int    `json:"code"`
	Text string `json:"text"`
}

var registerLifecycleRouteOnce sync.Once

func registerLifecycleRoute(t *testing.T) {
	t.Helper()
	registerLifecycleRouteOnce.Do(func() {
		msgService.GetMsgService().Register("test.echo.Echo", 100, 0, &lifecycleReq{}, &lifecycleReply{})
	})
}

type lifecycleServerImpl struct{ id string }

func (s *lifecycleServerImpl) GetServerId() string { return s.id }
func (s *lifecycleServerImpl) GetComponent(name string) component.Component {
	if name == "proxy" {
		return proxy.NewProxy()
	}
	return nil
}

// lifecycleForwarder is a scripted backend implementing RequestForwarder.
type lifecycleForwarder struct {
	delay   time.Duration
	gate    <-chan struct{}
	started chan struct{}
	once    sync.Once
}

func (f *lifecycleForwarder) Go(_, _, _ string, _ *rpc.Session, args *rpc.Args,
	reply interface{}, ret chan *client.Call) error {
	f.once.Do(func() {
		if f.started != nil {
			close(f.started)
		}
	})
	go func() {
		if f.delay > 0 {
			time.Sleep(f.delay)
		}
		if f.gate != nil {
			select {
			case <-f.gate:
			case <-time.After(5 * time.Second):
			}
		}
		if out, ok := reply.(*lifecycleReply); ok {
			out.Code = 0
			out.Text = "echo"
		}
		call := &client.Call{Args: args, Reply: reply}
		select {
		case ret <- call:
		default:
		}
	}()
	return nil
}

type lifecycleHarness struct {
	c    *Connector
	addr string
	sig  chan bool
	fwd  *lifecycleForwarder
}

func startLifecycleHarness(t *testing.T, fwd *lifecycleForwarder, extra ...Option) *lifecycleHarness {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	opts := []Option{
		WSListener(ln),
		Forwarder(fwd),
		HeartbeatInterval(100 * time.Millisecond),
		HeartbeatFactor(2), // idle timeout = 200ms
		ShutdownDrainTimeout(time.Second),
		WriteTimeout(time.Second),
	}
	opts = append(opts, extra...)
	c := NewConnector(opts...)
	c.OnInit(&lifecycleServerImpl{id: "lifecycle-test"})
	sig := make(chan bool, 1)
	c.OnRun(sig)

	t.Cleanup(func() {
		close(sig)
		c.OnDestroy() // idempotent via shutdownOnce
	})

	return &lifecycleHarness{c: c, addr: ln.Addr().String(), sig: sig, fwd: fwd}
}

func dialLifecycleWS(t *testing.T, addr string) *websocket.Conn {
	t.Helper()
	u := url.URL{Scheme: "ws", Host: addr, Path: "/"}
	ws, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	return ws
}

func sendLifecyclePkg(t *testing.T, ws *websocket.Conn, typ int, body []byte) {
	t.Helper()
	frame := pkg.Encode(typ, body)
	if err := ws.WriteMessage(websocket.BinaryMessage, *frame); err != nil {
		t.Fatalf("send pkg type %d: %v", typ, err)
	}
}

func sendLifecycleHandshake(t *testing.T, ws *websocket.Conn) {
	t.Helper()
	body, _ := json.Marshal(map[string]interface{}{
		"sys": map[string]interface{}{"type": "js", "version": 0, "protoVersion": 1},
	})
	sendLifecyclePkg(t, ws, pkg.TYPE_HANDSHAKE, body)
}

// readLifecycleFrame reads one package with a deadline.
func readLifecycleFrame(t *testing.T, ws *websocket.Conn, timeout time.Duration) (int, []byte) {
	t.Helper()
	_ = ws.SetReadDeadline(time.Now().Add(timeout))
	_, data, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("read frame: %v", err)
	}
	return pkg.Decode(data)
}

// waitLifecycleResponse drains frames until a DATA response with msgId is seen.
func waitLifecycleResponse(t *testing.T, ws *websocket.Conn, msgID int, timeout time.Duration) []byte {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		remaining := time.Until(deadline)
		typ, body := readLifecycleFrame(t, ws, remaining)
		if typ != pkg.TYPE_DATA {
			continue
		}
		id, mt, _, payload := message.Decode(body)
		if mt == message.TYPE_RESPONSE && id == msgID {
			return payload
		}
	}
	t.Fatalf("timeout waiting response msgId=%d", msgID)
	return nil
}

func waitLifecycleCount(t *testing.T, m *connector.SessionMap, want int64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if m.Count() == want {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("session count = %d, want %d", m.Count(), want)
}

func waitLifecycleClosed(t *testing.T, ws *websocket.Conn, timeout time.Duration) {
	t.Helper()
	_ = ws.SetReadDeadline(time.Now().Add(timeout))
	for {
		if _, _, err := ws.ReadMessage(); err != nil {
			return
		}
	}
}

// TestHandshakeRegistrationDuplicateAndHeartbeatTimeout covers the core
// registry invariants and the heartbeat renewal/timeout cleanup path.
func TestHandshakeRegistrationDuplicateAndHeartbeatTimeout(t *testing.T) {
	registerLifecycleRoute(t)
	h := startLifecycleHarness(t, &lifecycleForwarder{})
	m := h.c.GetSessionMap()

	ws := dialLifecycleWS(t, h.addr)
	defer ws.Close()

	sendLifecycleHandshake(t, ws)
	typ, body := readLifecycleFrame(t, ws, 3*time.Second)
	if typ != pkg.TYPE_HANDSHAKE {
		t.Fatalf("first frame type = %d, want HANDSHAKE(%d)", typ, pkg.TYPE_HANDSHAKE)
	}
	var hs struct {
		Code int `json:"code"`
		Sys  struct {
			Heartbeat int64             `json:"heartbeat"`
			Dict      map[string]uint32 `json:"dict"`
		} `json:"sys"`
	}
	if err := json.Unmarshal(body, &hs); err != nil {
		t.Fatalf("decode handshake: %v", err)
	}
	if hs.Code != 200 {
		t.Fatalf("handshake code = %d, want 200", hs.Code)
	}
	if hs.Sys.Dict["test.echo.Echo"] != 100 {
		t.Fatalf("route dict = %+v, want test.echo.Echo=100", hs.Sys.Dict)
	}

	waitLifecycleCount(t, m, 1, 3*time.Second)
	ids := m.SessionIDs()
	if len(ids) != 1 {
		t.Fatalf("session ids = %v, want exactly one", ids)
	}
	sid := ids[0]
	if _, err := m.GetAgent(sid); err != nil {
		t.Fatalf("GetAgent(%d): %v", sid, err)
	}

	// Duplicate handshake on the same connection: no duplicate registration.
	sendLifecycleHandshake(t, ws)
	if typ, _ := readLifecycleFrame(t, ws, 3*time.Second); typ != pkg.TYPE_HANDSHAKE {
		t.Fatalf("duplicate handshake reply type = %d", typ)
	}
	waitLifecycleCount(t, m, 1, time.Second)
	if got := m.SessionIDs(); len(got) != 1 || got[0] != sid {
		t.Fatalf("after duplicate handshake ids = %v, want [%d]", got, sid)
	}

	// Request/response preserves the original message id.
	req := message.Encode(1, message.TYPE_REQUEST, 100, []byte(`{"text":"hi"}`))
	frame := pkg.Encode(pkg.TYPE_DATA, req)
	if err := ws.WriteMessage(websocket.BinaryMessage, *frame); err != nil {
		t.Fatalf("send request: %v", err)
	}
	payload := waitLifecycleResponse(t, ws, 1, 3*time.Second)
	var reply lifecycleReply
	if err := json.Unmarshal(payload, &reply); err != nil || reply.Text != "echo" {
		t.Fatalf("unexpected response payload %q err=%v", payload, err)
	}

	// Renew heartbeats every 40ms (idle timeout is 200ms): stay registered.
	stopHB := make(chan struct{})
	var hbWG sync.WaitGroup
	hbWG.Add(1)
	go func() {
		defer hbWG.Done()
		ticker := time.NewTicker(40 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-stopHB:
				return
			case <-ticker.C:
				f := pkg.Encode(pkg.TYPE_HEARTBEAT, nil)
				_ = ws.WriteMessage(websocket.BinaryMessage, *f)
			}
		}
	}()
	time.Sleep(350 * time.Millisecond)
	if m.Count() != 1 {
		t.Fatalf("count during heartbeat renewal = %d, want 1", m.Count())
	}
	close(stopHB)
	hbWG.Wait()

	// Silence -> watchdog (200ms) closes the connection and cleans up.
	waitLifecycleClosed(t, ws, 3*time.Second)
	waitLifecycleCount(t, m, 0, 3*time.Second)

	// Repeated cleanup must not drive the counter negative.
	if a, err := m.GetAgent(sid); err == nil {
		m.DelSession(a)
		m.DelSession(a)
	}
	if m.Count() != 0 {
		t.Fatalf("count after repeated cleanup = %d, want 0", m.Count())
	}
}

// TestClientDisconnectLateResponse verifies that a backend result arriving
// after the client disconnected is dropped and delivery never blocks.
func TestClientDisconnectLateResponse(t *testing.T) {
	registerLifecycleRoute(t)
	gate := make(chan struct{})
	fwd := &lifecycleForwarder{gate: gate, started: make(chan struct{})}
	h := startLifecycleHarness(t, fwd)
	m := h.c.GetSessionMap()

	ws := dialLifecycleWS(t, h.addr)
	defer ws.Close()
	sendLifecycleHandshake(t, ws)
	readLifecycleFrame(t, ws, 3*time.Second)
	waitLifecycleCount(t, m, 1, 3*time.Second)

	req := message.Encode(2, message.TYPE_REQUEST, 100, []byte(`{"text":"late"}`))
	frame := pkg.Encode(pkg.TYPE_DATA, req)
	if err := ws.WriteMessage(websocket.BinaryMessage, *frame); err != nil {
		t.Fatalf("send request: %v", err)
	}
	select {
	case <-fwd.started:
	case <-time.After(3 * time.Second):
		t.Fatal("forwarder did not start")
	}

	// Client goes away while the backend call is outstanding.
	ws.Close()
	waitLifecycleCount(t, m, 0, 3*time.Second)

	// Backend responds late; the buffered result channel absorbs the send and
	// the agent's writer is already gone. No panic/block expected (run with -race).
	close(gate)
	time.Sleep(200 * time.Millisecond)
	if m.Count() != 0 {
		t.Fatalf("count after late response = %d, want 0", m.Count())
	}
}

// TestShutdownBoundedDrain verifies the ordered shutdown: listener stops
// accepting first, in-flight requests are drained within the budget, then the
// table is cleared and OnDestroy returns bounded.
func TestShutdownBoundedDrain(t *testing.T) {
	registerLifecycleRoute(t)
	fwd := &lifecycleForwarder{delay: 150 * time.Millisecond, started: make(chan struct{})}
	h := startLifecycleHarness(t, fwd, ShutdownDrainTimeout(3*time.Second))
	m := h.c.GetSessionMap()

	ws := dialLifecycleWS(t, h.addr)
	defer ws.Close()
	sendLifecycleHandshake(t, ws)
	readLifecycleFrame(t, ws, 3*time.Second)
	waitLifecycleCount(t, m, 1, 3*time.Second)

	req := message.Encode(3, message.TYPE_REQUEST, 100, []byte(`{"text":"drain"}`))
	frame := pkg.Encode(pkg.TYPE_DATA, req)
	if err := ws.WriteMessage(websocket.BinaryMessage, *frame); err != nil {
		t.Fatalf("send request: %v", err)
	}
	<-fwd.started

	done := make(chan struct{})
	var elapsed time.Duration
	go func() {
		start := time.Now()
		h.c.OnDestroy()
		elapsed = time.Since(start)
		close(done)
	}()

	// The delayed response must still be delivered during the drain window.
	payload := waitLifecycleResponse(t, ws, 3, 3*time.Second)
	if string(payload) == "" {
		t.Fatal("drained response payload empty")
	}

	select {
	case <-done:
		if elapsed > 3*time.Second {
			t.Fatalf("OnDestroy took %v, exceeds bounded drain", elapsed)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("OnDestroy did not return")
	}
	waitLifecycleCount(t, m, 0, 2*time.Second)

	if c, err := net.DialTimeout("tcp", h.addr, time.Second); err == nil {
		_ = c.Close()
		t.Fatal("new connection accepted after shutdown")
	}
}
