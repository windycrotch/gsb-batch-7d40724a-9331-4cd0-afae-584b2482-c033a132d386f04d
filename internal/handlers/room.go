package handlers

import (
	"fmt"
	"os"
	"strings"
	"time"
	w "v/pkg/webrtc"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/websocket/v2"
	guuid "github.com/google/uuid"
)

// RoomCreate starts a new room. The room uuid is generated server-side and
// the browser is redirected to the room page. An optional ?uuid=<name> query
// parameter allows creating (or re-creating after recycling) a room with a
// explicit name; this also keeps the named-room lifecycle drivable by
// scripts and tests.
func RoomCreate(c *fiber.Ctx) error {
	uuid := strings.TrimSpace(c.Query("uuid"))
	if uuid == "" {
		uuid = guuid.New().String()
	}

	w.CreateRoom(uuid)
	return c.Redirect(fmt.Sprintf("/room/%s", uuid))
}

// Room renders the join page for an existing live room. A uuid whose room
// has never existed or has been reclaimed gets the same not-found result as
// any unknown resource: HTTP 404 plus an explicit "room closed" page (the
// NoRoom template branch), never a join page bound to an old room.
func Room(c *fiber.Ctx) error {
	uuid := c.Params("uuid")
	if uuid == "" {
		c.Status(fiber.StatusBadRequest)
		return nil
	}

	room := w.GetRoom(uuid)
	if room == nil {
		c.Status(fiber.StatusNotFound)
		return c.Render("peer", fiber.Map{
			"NoRoom":   "true",
			"RoomUUID": uuid,
		}, "layouts/main")
	}

	wsScheme := "ws"
	if os.Getenv("ENVIRONMENT") == "PRODUCTION" {
		wsScheme = "wss"
	}

	suuid := room.SUUID
	return c.Render("peer", fiber.Map{
		"RoomWebsocketAddr":   fmt.Sprintf("%s://%s/room/%s/websocket", wsScheme, c.Hostname(), uuid),
		"RoomLink":            fmt.Sprintf("%s://%s/room/%s", c.Protocol(), c.Hostname(), uuid),
		"ChatWebsocketAddr":   fmt.Sprintf("%s://%s/room/%s/chat/websocket", wsScheme, c.Hostname(), uuid),
		"ViewerWebsocketAddr": fmt.Sprintf("%s://%s/room/%s/viewer/websocket", wsScheme, c.Hostname(), uuid),
		"StreamLink":          fmt.Sprintf("%s://%s/stream/%s", c.Protocol(), c.Hostname(), suuid),
		"Type":                "room",
	}, "layouts/main")
}

// RoomWebsocket serves the WebRTC signaling connection for a room. The
// registry admission brackets the whole connection lifetime: the room is
// kept alive while this connection is open and becomes eligible for
// reclamation once it (and every other connection) leaves.
func RoomWebsocket(c *websocket.Conn) {
	uuid := c.Params("uuid")
	if uuid == "" {
		return
	}

	room := w.AcquireRoom(uuid)
	if room == nil {
		rejectClosedWebsocket(c, "room does not exist or has been closed")
		return
	}
	defer w.ReleaseRoom(room)

	w.RoomConn(c, room.Peers)
}

// createOrGetRoom preserves the original helper entry point for callers and
// tests: it creates the room and its stream mapping if absent and returns
// the uuid, derived stream uuid and room. The lifecycle (vacancy
// reclamation) is owned by the registry.
func createOrGetRoom(uuid string) (string, string, *w.Room) {
	return w.CreateRoom(uuid)
}

func RoomViewerWebsocket(c *websocket.Conn) {
	uuid := c.Params("uuid")
	if uuid == "" {
		return
	}

	room := w.AcquireRoom(uuid)
	if room == nil {
		rejectClosedWebsocket(c, "room does not exist or has been closed")
		return
	}
	defer w.ReleaseRoom(room)

	roomViewerConn(c, room.Peers)
}

func roomViewerConn(c *websocket.Conn, p *w.Peers) {
	defer c.Close()

	// The count stream only writes once per second, so run a read pump to
	// notice the client closing immediately instead of waiting for the
	// next tick's write to fail (which would delay room reclamation).
	disconnected := make(chan struct{})
	go func() {
		defer close(disconnected)
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}()

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-disconnected:
			return
		case <-ticker.C:
			writer, err := c.Conn.NextWriter(websocket.TextMessage)
			if err != nil {
				return
			}
			if _, err := writer.Write([]byte(fmt.Sprintf("%d", p.PeerCount()))); err != nil {
				return
			}
			if err := writer.Close(); err != nil {
				return
			}
		}
	}
}

// rejectClosedWebsocket sends a policy-violation close frame on an already
// upgraded connection and closes it. The route guards normally reject the
// HTTP handshake with 404 before upgrade; this is the race-safe fallback
// when reclamation wins the lookup.
func rejectClosedWebsocket(c *websocket.Conn, reason string) {
	_ = c.WriteControl(
		websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.ClosePolicyViolation, reason),
		time.Now().Add(time.Second),
	)
	_ = c.Close()
}

type websocketMessage struct {
	Event string `json:"event"`
	Data  string `json:"data"`
}
