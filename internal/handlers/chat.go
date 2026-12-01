package handlers

import (
	"fmt"
	"os"
	"v/pkg/chat"
	w "v/pkg/webrtc"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/websocket/v2"
)

// RoomChat renders the standalone chat page for a room. The chat widget is
// normally embedded in the room/stream pages; this route keeps the direct
// /room/:uuid/chat link usable and reports the same not-found result for
// reclaimed rooms.
func RoomChat(c *fiber.Ctx) error {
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

	return c.Render("chat", fiber.Map{
		"ChatWebsocketAddr": fmt.Sprintf("%s://%s/room/%s/chat/websocket", wsScheme, c.Hostname(), uuid),
		"RoomLink":          fmt.Sprintf("%s://%s/room/%s", c.Protocol(), c.Hostname(), uuid),
		"StreamLink":        fmt.Sprintf("%s://%s/stream/%s", c.Protocol(), c.Hostname(), room.SUUID),
		"Type":              "room",
	}, "layouts/main")
}

// RoomChatWebsocket attaches a chat connection to the room's hub. The
// registry reference covers the whole readPump lifetime, so a room with a
// live chat connection is never reclaimed, and a chat connection racing a
// reclamation either joins the live generation or is rejected.
func RoomChatWebsocket(c *websocket.Conn) {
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

	chat.PeerChatConn(c.Conn, room.Hub)
}

// StreamChatWebsocket serves chat for the /stream/:suuid mapping, which is
// the same Room instance as the originating /room/:uuid room.
func StreamChatWebsocket(c *websocket.Conn) {
	suuid := c.Params("suuid")
	if suuid == "" {
		return
	}

	room := w.AcquireStream(suuid)
	if room == nil {
		rejectClosedWebsocket(c, "stream does not exist or has been closed")
		return
	}
	defer w.ReleaseRoom(room)

	chat.PeerChatConn(c.Conn, room.Hub)
}
