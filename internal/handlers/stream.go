package handlers

import (
	"fmt"
	"os"
	"time"
	w "v/pkg/webrtc"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/websocket/v2"
)

// Stream renders the live-stream page for a stream mapping key. When the
// room (and therefore its stream mapping) has been reclaimed it renders the
// explicit NoStream state instead of a blank page or an error.
func Stream(c *fiber.Ctx) error {
	suuid := c.Params("suuid")
	if suuid == "" {
		c.Status(fiber.StatusBadRequest)
		return nil
	}

	wsScheme := "ws"
	if os.Getenv("ENVIRONMENT") == "PRODUCTION" {
		wsScheme = "wss"
	}

	if room := w.GetStream(suuid); room != nil {
		return c.Render("stream", fiber.Map{
			"StreamWebsocketAddr": fmt.Sprintf("%s://%s/stream/%s/websocket", wsScheme, c.Hostname(), suuid),
			"ChatWebsocketAddr":   fmt.Sprintf("%s://%s/stream/%s/chat/websocket", wsScheme, c.Hostname(), suuid),
			"ViewerWebsocketAddr": fmt.Sprintf("%s://%s/stream/%s/viewer/websocket", wsScheme, c.Hostname(), suuid),
			"Type":                "stream",
		}, "layouts/main")
	}

	return c.Render("stream", fiber.Map{
		"NoStream": "true",
		"Leave":    "true",
	}, "layouts/main")
}

func StreamWebsocket(c *websocket.Conn) {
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

	w.StreamConn(c, room.Peers)
}

func StreamViewerWebsocket(c *websocket.Conn) {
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

	viewerConn(c, room.Peers)
}

func viewerConn(c *websocket.Conn, p *w.Peers) {
	defer c.Close()

	// Read pump so a closed viewer is detected immediately rather than at
	// the next one-second count tick.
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
