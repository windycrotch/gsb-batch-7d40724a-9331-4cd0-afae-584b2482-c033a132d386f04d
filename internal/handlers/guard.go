package handlers

import (
	w "v/pkg/webrtc"

	"github.com/gofiber/fiber/v2"
)

// GuardRoomWS wraps a WebSocket fiber.Handler for /room/:uuid routes and
// rejects the upgrade with 404 when no live room exists for the uuid. This
// gives clients a clear "not exist" handshake result instead of an upgraded
// connection that is immediately closed. The handler-level AcquireRoom call
// still covers the concurrent reclamation race.
func GuardRoomWS(next fiber.Handler) fiber.Handler {
	return func(c *fiber.Ctx) error {
		if w.GetRoom(c.Params("uuid")) == nil {
			return c.SendStatus(fiber.StatusNotFound)
		}
		return next(c)
	}
}

// GuardStreamWS is the /stream/:suuid counterpart of GuardRoomWS.
func GuardStreamWS(next fiber.Handler) fiber.Handler {
	return func(c *fiber.Ctx) error {
		if w.GetStream(c.Params("suuid")) == nil {
			return c.SendStatus(fiber.StatusNotFound)
		}
		return next(c)
	}
}
