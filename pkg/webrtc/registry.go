package webrtc

import (
	"crypto/sha256"
	"encoding/hex"
	"log"
	"strings"

	"v/pkg/chat"

	"github.com/pion/webrtc/v3"
)

// StreamID derives the stable live-stream mapping key for a room uuid.
// The /stream/:suuid link is the sha256 hex of the room uuid, as in the
// original createOrGetRoom mapping.
func StreamID(uuid string) string {
	sum := sha256.Sum256([]byte(uuid))
	return hex.EncodeToString(sum[:])
}

// ensureMapsLocked initializes the global maps if the server entry has not
// done so yet (e.g. in unit tests that exercise the registry directly).
// Callers must hold RoomsLock (write or read is enough for the nil check;
// the assignment happens under the same lock).
func ensureMapsLocked() {
	if Rooms == nil {
		Rooms = make(map[string]*Room)
	}
	if Streams == nil {
		Streams = make(map[string]*Room)
	}
}

// NewRoom builds a fully wired room generation: its peer/track registry and
// its independent chat hub. Each call creates fresh state; reclaiming a room
// and creating the same uuid again therefore yields a new Room with a new Hub
// and new Peers, so old chat traffic can never reach the new room.
func NewRoom(uuid string) *Room {
	return &Room{
		UUID:  uuid,
		SUUID: StreamID(uuid),
		Peers: &Peers{
			TrackLocals: make(map[string]*webrtc.TrackLocalStaticRTP),
		},
		Hub: chat.NewHub(),
	}
}

// CreateRoom returns the live room for uuid, creating it (together with its
// stream mapping) when absent. If a live room already exists it is returned
// unchanged (create-or-get). A room that has been reclaimed is never still
// present in the maps, so this always creates a fresh generation after
// recycling.
func CreateRoom(uuid string) (string, string, *Room) {
	// Own the name's backing array: Fiber/fasthttp request-derived strings
	// may alias reusable request buffers and must not be retained in the
	// long-lived room registry.
	uuid = strings.Clone(uuid)
	suuid := StreamID(uuid)

	RoomsLock.Lock()
	defer RoomsLock.Unlock()
	ensureMapsLocked()

	if room := Rooms[uuid]; room != nil && !room.closed {
		if _, ok := Streams[suuid]; !ok {
			Streams[suuid] = room
		}
		return uuid, suuid, room
	}

	room := NewRoom(uuid)
	Rooms[uuid] = room
	Streams[suuid] = room
	return uuid, suuid, room
}

// GetRoom returns the live room for uuid, or nil when it does not exist or
// has been reclaimed.
func GetRoom(uuid string) *Room {
	RoomsLock.RLock()
	defer RoomsLock.RUnlock()

	room := Rooms[uuid]
	if room == nil || room.closed {
		return nil
	}
	return room
}

// GetStream returns the live room behind a stream mapping key, or nil.
func GetStream(suuid string) *Room {
	RoomsLock.RLock()
	defer RoomsLock.RUnlock()

	room := Streams[suuid]
	if room == nil || room.closed {
		return nil
	}
	return room
}

// AcquireRoom admits one WebSocket connection to the room named uuid.
// The room's active connection counter is incremented atomically with the
// lookup, so a reclamation running concurrently either sees the increment
// (and keeps the room alive) or the lookup fails (and the caller gets the
// not-exist result). The caller MUST call ReleaseRoom exactly once when the
// connection handler returns.
func AcquireRoom(uuid string) *Room {
	RoomsLock.Lock()
	defer RoomsLock.Unlock()

	room := Rooms[uuid]
	if room == nil || room.closed {
		return nil
	}
	room.active++
	return room
}

// AcquireStream is AcquireRoom for /stream/:suuid endpoints; both mappings
// point at the same Room instance.
func AcquireStream(suuid string) *Room {
	RoomsLock.Lock()
	defer RoomsLock.Unlock()

	room := Streams[suuid]
	if room == nil || room.closed {
		return nil
	}
	room.active++
	return room
}

// ReleaseRoom releases one admitted connection. When the last connection
// leaves (active reaches zero) the room is reclaimed: both the Rooms and
// Streams entries are removed atomically and the room's chat hub is shut
// down. The map deletion and the counter decrement happen under RoomsLock,
// which makes the reclaim decision linearizable with Acquire/Create.
func ReleaseRoom(room *Room) {
	if room == nil {
		return
	}

	RoomsLock.Lock()
	if room.active > 0 {
		room.active--
	} else {
		// Defensive: a release without a matching acquire must never drive
		// the counter negative.
		room.active = 0
	}

	if room.active > 0 || room.closed {
		RoomsLock.Unlock()
		return
	}

	// Vacant. Remove both mappings only if they still point at this exact
	// generation (a same-name recreation may already have replaced them in
	// theory; the lock makes that impossible while we hold it, but the
	// identity checks keep the invariant explicit).
	if current := Rooms[room.UUID]; current == room {
		delete(Rooms, room.UUID)
	}
	if current := Streams[room.SUUID]; current == room {
		delete(Streams, room.SUUID)
	}
	room.closed = true
	hub := room.Hub
	RoomsLock.Unlock()

	// Tear down room-owned resources outside the global registry lock so
	// hub shutdown / connection cleanup never blocks new admissions.
	if hub != nil {
		hub.Close()
	}
	log.Printf("room %s (stream %s) reclaimed after all connections left", room.UUID, room.SUUID)
}

// ActiveConnections reports the number of admitted connections for a room.
// It is intended for diagnostics and tests.
func ActiveConnections(room *Room) int {
	if room == nil {
		return 0
	}
	RoomsLock.RLock()
	defer RoomsLock.RUnlock()
	return room.active
}
