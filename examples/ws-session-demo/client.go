package main

import (
	"encoding/json"
	"fmt"
	"net/url"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/kudoochui/kudos/protocol/pomelo/message"
	"github.com/kudoochui/kudos/protocol/pomelo/pkg"
)

// pkgEvent is one decoded pomelo package received from the server.
type pkgEvent struct {
	PkgType int
	Body    []byte
	// MsgId/MsgType/Route/Payload are populated for TYPE_DATA packages.
	MsgId   int
	MsgType int
	Route   uint16
	Payload []byte
}

// wsClient is a minimal pomelo-over-WebSocket client used by the verification
// scenarios. It speaks the same wire protocol as a real game client:
// handshake (receives heartbeat interval + route dict), heartbeat, data
// requests matched by message id, and receives responses/pushes.
type wsClient struct {
	conn *websocket.Conn

	events chan pkgEvent
	errs   chan error
	done   chan struct{}

	writeMu   sync.Mutex
	closeOnce sync.Once
}

func dialWS(addr string) (*wsClient, error) {
	u := url.URL{Scheme: "ws", Host: addr, Path: "/"}
	conn, _, err := websocket.DefaultDialer.Dial(u.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}
	c := &wsClient{
		conn:   conn,
		events: make(chan pkgEvent, 512),
		errs:   make(chan error, 16),
		done:   make(chan struct{}),
	}
	go c.readLoop()
	return c, nil
}

func (c *wsClient) readLoop() {
	defer close(c.done)
	for {
		_, data, err := c.conn.ReadMessage()
		if err != nil {
			select {
			case c.errs <- err:
			default:
			}
			return
		}
		pkgType, body := pkg.Decode(data)
		ev := pkgEvent{PkgType: pkgType, Body: body}
		if pkgType == pkg.TYPE_DATA {
			id, mt, route, payload := message.Decode(body)
			ev.MsgId, ev.MsgType, ev.Route, ev.Payload = id, mt, route, payload
		}
		select {
		case c.events <- ev:
		default:
			// Buffer overflow must not block the reader; the scenario drains
			// continuously. Dropping here would fail a scenario loudly via
			// waitEvent timeouts.
			select {
			case c.errs <- fmt.Errorf("event buffer full"):
			default:
			}
		}
	}
}

func (c *wsClient) sendFrame(frame *[]byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return c.conn.WriteMessage(websocket.BinaryMessage, *frame)
}

func (c *wsClient) sendPkg(pkgType int, body []byte) error {
	frame := pkg.Encode(pkgType, body)
	return c.sendFrame(frame)
}

func (c *wsClient) sendHandshake() (map[string]interface{}, error) {
	body, _ := json.Marshal(map[string]interface{}{
		"sys": map[string]interface{}{
			"type":         "js",
			"version":      0,
			"protoVersion": 1,
		},
	})
	if err := c.sendPkg(pkg.TYPE_HANDSHAKE, body); err != nil {
		return nil, err
	}
	ev, err := c.waitPkg(pkg.TYPE_HANDSHAKE, 3*time.Second)
	if err != nil {
		return nil, err
	}
	var resp map[string]interface{}
	if err := json.Unmarshal(ev.Body, &resp); err != nil {
		return nil, fmt.Errorf("decode handshake response: %w", err)
	}
	return resp, nil
}

func (c *wsClient) sendHeartbeat() error {
	return c.sendPkg(pkg.TYPE_HEARTBEAT, nil)
}

// startHeartbeat sends a heartbeat every interval until stop is closed.
func (c *wsClient) startHeartbeat(interval time.Duration, stop <-chan struct{}) {
	go func() {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				_ = c.sendHeartbeat()
			}
		}
	}()
}

// sendRequest encodes a TYPE_REQUEST data message with the given id/route and
// sends it wrapped in a TYPE_DATA package.
func (c *wsClient) sendRequest(msgId int, routeId uint16, payload []byte) error {
	msg := message.Encode(msgId, message.TYPE_REQUEST, routeId, payload)
	frame := pkg.Encode(pkg.TYPE_DATA, msg)
	return c.sendFrame(frame)
}

func (c *wsClient) close() {
	c.closeOnce.Do(func() {
		_ = c.conn.Close()
	})
}

// waitPkg waits for a package of the given type, skipping other events.
func (c *wsClient) waitPkg(wantType int, timeout time.Duration) (*pkgEvent, error) {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		select {
		case ev := <-c.events:
			if ev.PkgType == wantType {
				return &ev, nil
			}
		case err := <-c.errs:
			return nil, fmt.Errorf("connection error while waiting pkg type %d: %w", wantType, err)
		case <-deadline.C:
			return nil, fmt.Errorf("timeout waiting pkg type %d", wantType)
		case <-c.done:
			return nil, fmt.Errorf("connection closed while waiting pkg type %d", wantType)
		}
	}
}

// waitResponse waits for a DATA response with the given message id.
func (c *wsClient) waitResponse(msgId int, timeout time.Duration) (*pkgEvent, error) {
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		select {
		case ev := <-c.events:
			if ev.PkgType == pkg.TYPE_DATA && ev.MsgType == message.TYPE_RESPONSE && ev.MsgId == msgId {
				return &ev, nil
			}
		case err := <-c.errs:
			return nil, fmt.Errorf("connection error waiting response %d: %w", msgId, err)
		case <-deadline.C:
			return nil, fmt.Errorf("timeout waiting response msgId=%d", msgId)
		case <-c.done:
			return nil, fmt.Errorf("connection closed waiting response msgId=%d", msgId)
		}
	}
}

// drainEvents returns all currently queued events without blocking.
func (c *wsClient) drainEvents() []pkgEvent {
	var out []pkgEvent
	for {
		select {
		case ev := <-c.events:
			out = append(out, ev)
		default:
			return out
		}
	}
}

// collect reads events until the stop predicate reports true or the timeout
// elapses. Every event observed along the way is returned so scenarios can
// assert on the full frame sequence.
func (c *wsClient) collect(timeout time.Duration, stop func(evs []pkgEvent) bool) ([]pkgEvent, error) {
	var evs []pkgEvent
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	for {
		select {
		case ev := <-c.events:
			evs = append(evs, ev)
		case err := <-c.errs:
			return evs, err
		case <-c.done:
			return evs, fmt.Errorf("connection closed while collecting events")
		case <-deadline.C:
			if stop != nil && stop(evs) {
				return evs, nil
			}
			return evs, fmt.Errorf("collect timeout after %v", timeout)
		}
		if stop != nil && stop(evs) {
			return evs, nil
		}
	}
}

// waitClosed waits until the server closes the connection (read loop ends).
func (c *wsClient) waitClosed(timeout time.Duration) error {
	select {
	case <-c.done:
		return nil
	case <-time.After(timeout):
		return fmt.Errorf("connection was not closed within %v", timeout)
	}
}
