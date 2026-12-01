package server

// Test harness that drives the real Server through a real WebSocket
// connection. Only Discord voice and the audio source are faked. Everything
// else - message routing, player bookkeeping, migration handoff, REST
// handlers - is production code.

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/disgoorg/snowflake/v2"
	"github.com/gorilla/websocket"
	"github.com/shi-gg/linkdave/server/protocol"
	"github.com/shi-gg/linkdave/server/voice"
)

const (
	TEST_GUILD_ID     = snowflake.ID(1234567890)
	TEST_GUILD_ID_2   = snowflake.ID(1234567891)
	TEST_USER_ID      = snowflake.ID(987654321)
	TEST_CLIENT_ID    = snowflake.ID(111222333)
	TEST_CHANNEL_ID   = snowflake.ID(555666777)
	TEST_MESSAGE_WAIT = 2 * time.Second
)

// TEST_VOICE_EVENT is reused for every voice update; the fake connection
// never contacts the endpoint.
var TEST_VOICE_EVENT = protocol.VoiceServerEvent{
	Token:    "fake-token",
	GuildID:  TEST_GUILD_ID.String(),
	Endpoint: "wss://fake.example",
}

// harness owns a server, manager, fakes and a real WebSocket test client.
type harness struct {
	t       *testing.T
	server  *Server
	manager *voice.Manager
	sources *testFactory
	voices  *testVoiceFactory
	http    *httptest.Server
	client  *testClient
}

func newHarness(t *testing.T) *harness {
	t.Helper()

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	manager := voice.NewManager(logger)
	h := &harness{t: t, manager: manager, sources: &testFactory{}, voices: &testVoiceFactory{byGuild: make(map[snowflake.ID]*testVoiceConn)}}

	manager.SetSourceFactory(h.sources)
	manager.SetVoiceConnFactory(h.voices.create)

	h.server = NewServer(logger, manager, "test", "")
	// Stop the periodic stats ticker so it does not interleave with
	// assertions on the message stream.
	h.server.disableStatsTicker = true

	mux := http.NewServeMux()
	mux.HandleFunc("/ws", h.server.HandleWebSocket)
	h.server.RegisterRoutes(mux)
	h.http = httptest.NewServer(mux)

	h.client = newTestClient(t, h)
	t.Cleanup(func() {
		h.client.close()
		h.manager.Close()
		h.http.Close()
	})
	return h
}

// getPlayer returns the server-side player for TEST_GUILD_ID, if any.
func (h *harness) getPlayer(guildID snowflake.ID) *Player {
	return h.client.cli.getPlayer(guildID)
}

func (h *harness) playerCount() int {
	return h.server.PlayerCount()
}

// connectVoice completes the voice handshake for a guild and waits for the
// voiceConnect confirmation.
func (h *harness) connectVoice(guildID snowflake.ID) {
	h.t.Helper()
	h.client.voiceUpdate(h.t, guildID, "")
	h.client.expectOp(h.t, protocol.OpVoiceConnect)
}

// play starts playback and waits for the trackStart event, discarding any
// replaced/interrupted end from the previous track.
func (h *harness) play(guildID snowflake.ID, url string, startTime int64) {
	h.t.Helper()
	h.client.post(h.t, guildID, "play", protocol.RequestPlay{
		URL:         url,
		StartTime:   startTime,
		RequesterID: "requester-1",
	})
	h.client.waitOp(h.t, protocol.OpTrackStart)
}

// testClient is a raw WebSocket client that records server messages and
// exposes the server-side Client it controls.
type testClient struct {
	h      *harness
	ws     *websocket.Conn
	cli    *Client
	msgs   chan protocol.Message
	mu     sync.Mutex
	closed bool
}

func newTestClient(t *testing.T, h *harness) *testClient {
	t.Helper()

	url := "ws" + strings.TrimPrefix(h.http.URL, "http") + "/ws"
	ws, _, err := websocket.DefaultDialer.Dial(url, nil)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}

	c := &testClient{h: h, ws: ws, msgs: make(chan protocol.Message, 512)}

	ready := c.readOne()
	if ready.Op != protocol.OpReady {
		t.Fatalf("expected ready, got op %d", ready.Op)
	}
	readyData, ok := ready.Data.(protocol.ReadyData)
	if !ok {
		t.Fatalf("ready data has unexpected type %T", ready.Data)
	}
	sessionID := readyData.SessionID
	if sessionID == "" {
		t.Fatalf("ready message missing session id: %+v", readyData)
	}

	// Resolve the server-side client through the same registry REST uses.
	deadline := time.Now().Add(TEST_MESSAGE_WAIT)
	for {
		c.cli = h.server.getClientBySession(sessionID)
		if c.cli != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("server did not register session %q", sessionID)
		}
		time.Sleep(time.Millisecond)
	}

	go c.readLoop()
	return c
}

func (c *testClient) session() string { return c.cli.sessionID }

func (c *testClient) readOne() protocol.Message {
	_ = c.ws.SetReadDeadline(time.Now().Add(TEST_MESSAGE_WAIT))
	_, data, err := c.ws.ReadMessage()
	if err != nil {
		return protocol.Message{Op: 255}
	}

	var msg protocol.Message
	var raw struct {
		Op   uint8           `json:"op"`
		Data json.RawMessage `json:"d"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return protocol.Message{Op: 255}
	}
	msg.Op = raw.Op
	msg.Data = decodeData(raw.Op, raw.Data)
	return msg
}

// decodeData unmarshals the payload into the concrete type for known ops so
// tests can assert on fields. Unknown ops are returned as raw maps.
func decodeData(op uint8, data json.RawMessage) any {
	switch op {
	case protocol.OpReady:
		var v protocol.ReadyData
		_ = json.Unmarshal(data, &v)
		return v
	case protocol.OpVoiceConnect:
		var v protocol.VoiceConnectData
		_ = json.Unmarshal(data, &v)
		return v
	case protocol.OpVoiceDisconnect:
		var v protocol.VoiceDisconnectData
		_ = json.Unmarshal(data, &v)
		return v
	case protocol.OpPlayerUpdate:
		var v protocol.PlayerUpdateData
		_ = json.Unmarshal(data, &v)
		return v
	case protocol.OpTrackStart:
		var v protocol.TrackStartData
		_ = json.Unmarshal(data, &v)
		return v
	case protocol.OpTrackEnd:
		var v protocol.TrackEndData
		_ = json.Unmarshal(data, &v)
		return v
	case protocol.OpTrackError:
		var v protocol.TrackErrorData
		_ = json.Unmarshal(data, &v)
		return v
	case protocol.OpStats:
		var v protocol.StatsData
		_ = json.Unmarshal(data, &v)
		return v
	case protocol.OpNodeDraining:
		var v protocol.NodeDrainingData
		_ = json.Unmarshal(data, &v)
		return v
	case protocol.OpMigrateReady:
		var v protocol.MigrateReadyData
		_ = json.Unmarshal(data, &v)
		return v
	}

	var v map[string]any
	_ = json.Unmarshal(data, &v)
	return v
}

func (c *testClient) readLoop() {
	for {
		msg := c.readOne()
		if msg.Op == 255 {
			return
		}
		select {
		case c.msgs <- msg:
		default:
		}
	}
}

func (c *testClient) send(t *testing.T, msg protocol.Message) {
	t.Helper()
	_ = c.ws.SetWriteDeadline(time.Now().Add(TEST_MESSAGE_WAIT))
	data, _ := json.Marshal(msg)
	if err := c.ws.WriteMessage(websocket.TextMessage, data); err != nil {
		t.Fatalf("write failed: %v", err)
	}
}

// next returns the next server message, failing the test on timeout.
func (c *testClient) next(t *testing.T) protocol.Message {
	t.Helper()
	select {
	case msg := <-c.msgs:
		return msg
	case <-time.After(TEST_MESSAGE_WAIT):
		t.Fatalf("timed out waiting for server message")
		return protocol.Message{}
	}
}

// expectOp returns the next message and asserts its opcode.
func (c *testClient) expectOp(t *testing.T, op uint8) protocol.Message {
	t.Helper()
	msg := c.next(t)
	if msg.Op != op {
		t.Fatalf("expected op %d, got op %d (%+v)", op, msg.Op, msg.Data)
	}
	return msg
}

// drain returns all messages currently buffered, without failing.
func (c *testClient) drain() []protocol.Message {
	out := []protocol.Message{}
	for {
		select {
		case msg := <-c.msgs:
			out = append(out, msg)
		default:
			return out
		}
	}
}

// countOps counts buffered messages of a given opcode.
func (c *testClient) countOps(op uint8) int {
	n := 0
	for _, msg := range c.drain() {
		if msg.Op == op {
			n++
		}
	}
	return n
}

// waitOp blocks until a message of the given opcode arrives, discarding
// others, and returns it.
func (c *testClient) waitOp(t *testing.T, op uint8) protocol.Message {
	t.Helper()
	deadline := time.After(TEST_MESSAGE_WAIT * 2)
	for {
		select {
		case msg := <-c.msgs:
			if msg.Op == op {
				return msg
			}
		case <-deadline:
			t.Fatalf("timed out waiting for op %d", op)
			return protocol.Message{}
		}
	}
}

func (c *testClient) close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return
	}
	c.closed = true
	c.ws.Close()
}

// voiceUpdate sends a voiceUpdate payload.
func (c *testClient) voiceUpdate(t *testing.T, guildID snowflake.ID, migrateID string) {
	t.Helper()
	c.send(t, protocol.Message{
		Op: protocol.OpVoiceUpdate,
		Data: protocol.VoiceUpdateData{
			ClientID:  TEST_CLIENT_ID,
			GuildID:   guildID,
			ChannelID: TEST_CHANNEL_ID,
			SessionID: "discord-session",
			Event:     protocol.VoiceServerEvent{Token: "fake-token", GuildID: guildID.String(), Endpoint: "wss://fake.example"},
			MigrateID: migrateID,
		},
	})
}

// migrate sends a playerMigrate payload.
func (c *testClient) migrate(t *testing.T, guildID snowflake.ID) {
	t.Helper()
	c.send(t, protocol.Message{
		Op:   protocol.OpPlayerMigrate,
		Data: protocol.PlayerMigrateData{GuildID: guildID},
	})
}

// post issues a REST request against the test server. route is the last path
// segment ("play", "pause", "resume", "stop", "seek"); use "disconnect" for
// DELETE.
func (c *testClient) post(t *testing.T, guildID snowflake.ID, route string, body any) int {
	t.Helper()

	method := http.MethodPost
	var reader io.Reader
	if route == "disconnect" {
		method = http.MethodDelete
	} else if body != nil {
		data, _ := json.Marshal(body)
		reader = strings.NewReader(string(data))
	}

	path := fmt.Sprintf("/sessions/%s/players/%s/%s", c.session(), guildID.String(), route)
	if route == "disconnect" {
		path = fmt.Sprintf("/sessions/%s/players/%s", c.session(), guildID.String())
	}

	req, err := http.NewRequest(method, c.h.http.URL+path, reader)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")

	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	defer res.Body.Close()
	return res.StatusCode
}
