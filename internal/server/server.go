package server

import (
	"flag"
	"os"
	"time"

	"v/internal/handlers"
	w "v/pkg/webrtc"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/cors"
	"github.com/gofiber/fiber/v2/middleware/logger"
	"github.com/gofiber/template/html"
	"github.com/gofiber/websocket/v2"
)

var (
	addr = flag.String("addr", ":"+os.Getenv("PORT"), "")
	cert = flag.String("cert", "", "")
	key  = flag.String("key", "", "")
)

// NewApp builds the Fiber application and registers all routes. It is
// separated from Run so integration tests can serve the real application on
// an ephemeral listener.
func NewApp() *fiber.App {
	viewsDir := os.Getenv("VIEWS_DIR")
	if viewsDir == "" {
		viewsDir = "./views"
	}
	assetsDir := os.Getenv("ASSETS_DIR")
	if assetsDir == "" {
		assetsDir = "./assets"
	}

	engine := html.New(viewsDir, ".html")
	app := fiber.New(fiber.Config{Views: engine})
	app.Use(logger.New())
	app.Use(cors.New())

	app.Get("/", handlers.Welcome)
	app.Get("/room/create", handlers.RoomCreate)
	app.Get("/room/:uuid", handlers.Room)
	app.Get("/room/:uuid/websocket", handlers.GuardRoomWS(websocket.New(handlers.RoomWebsocket, websocket.Config{
		HandshakeTimeout: 10 * time.Second,
	})))
	app.Get("/room/:uuid/chat", handlers.RoomChat)
	app.Get("/room/:uuid/chat/websocket", handlers.GuardRoomWS(websocket.New(handlers.RoomChatWebsocket)))
	app.Get("/room/:uuid/viewer/websocket", handlers.GuardRoomWS(websocket.New(handlers.RoomViewerWebsocket)))
	app.Get("/stream/:suuid", handlers.Stream)
	app.Get("/stream/:suuid/websocket", handlers.GuardStreamWS(websocket.New(handlers.StreamWebsocket, websocket.Config{
		HandshakeTimeout: 10 * time.Second,
	})))
	app.Get("/stream/:suuid/chat/websocket", handlers.GuardStreamWS(websocket.New(handlers.StreamChatWebsocket)))
	app.Get("/stream/:suuid/viewer/websocket", handlers.GuardStreamWS(websocket.New(handlers.StreamViewerWebsocket)))
	app.Static("/", assetsDir)

	w.Rooms = make(map[string]*w.Room)
	w.Streams = make(map[string]*w.Room)
	go dispatchKeyFrames()
	return app
}

func Run() error {
	flag.Parse()

	if *addr == ":" {
		*addr = ":8080"
	}

	app := NewApp()
	if *cert != "" {
		return app.ListenTLS(*addr, *cert, *key)
	}
	return app.Listen(*addr)
}

// dispatchKeyFrames periodically requests key frames from every live room.
// The room list is snapshotted under the registry read lock because rooms
// are created and reclaimed concurrently; dispatching outside the lock
// avoids holding RoomsLock during WebRTC writes.
func dispatchKeyFrames() {
	ticker := time.NewTicker(time.Second * 3)
	defer ticker.Stop()

	for range ticker.C {
		w.RoomsLock.RLock()
		rooms := make([]*w.Room, 0, len(w.Rooms))
		for _, room := range w.Rooms {
			rooms = append(rooms, room)
		}
		w.RoomsLock.RUnlock()

		for _, room := range rooms {
			room.Peers.DispatchKeyFrame()
		}
	}
}
