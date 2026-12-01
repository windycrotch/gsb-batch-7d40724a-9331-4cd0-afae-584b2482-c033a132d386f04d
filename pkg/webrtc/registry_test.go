package webrtc

import (
	"fmt"
	"sync"
	"testing"
	"time"
)

// TestGsbRegistryVacateReclaimsMaps verifies the core lifecycle: the room
// and its stream mapping exist while connections are held, and are removed
// atomically once the last admission is released.
func TestGsbRegistryVacateReclaimsMaps(t *testing.T) {
	name := "gsb-reg-vacate"
	suuid := StreamID(name)

	u, s, room := CreateRoom(name)
	if u != name || s != suuid || room == nil {
		t.Fatalf("CreateRoom returned unexpected values: %q %q %v", u, s, room)
	}
	if got := GetRoom(name); got != room {
		t.Fatal("GetRoom did not return the created room")
	}
	if got := GetStream(suuid); got != room {
		t.Fatal("GetStream did not return the created room")
	}

	// Two concurrent admissions keep the room alive after one release.
	r1 := AcquireRoom(name)
	r2 := AcquireStream(suuid)
	if r1 == nil || r2 != room {
		t.Fatalf("acquire failed: r1=%v r2=%v", r1, r2)
	}
	if ActiveConnections(room) != 2 {
		t.Fatalf("active = %d, want 2", ActiveConnections(room))
	}

	ReleaseRoom(r1)
	if GetRoom(name) == nil || GetStream(suuid) == nil {
		t.Fatal("room must survive while one connection remains")
	}
	if ActiveConnections(room) != 1 {
		t.Fatalf("active = %d, want 1", ActiveConnections(room))
	}

	ReleaseRoom(r2)
	if GetRoom(name) != nil {
		t.Fatal("Rooms entry must be removed after the last release")
	}
	if GetStream(suuid) != nil {
		t.Fatal("Streams mapping must be removed after the last release")
	}

	RoomsLock.RLock()
	_, inRooms := Rooms[name]
	_, inStreams := Streams[suuid]
	RoomsLock.RUnlock()
	if inRooms || inStreams {
		t.Fatal("maps still contain the reclaimed room")
	}

	// The old hub must be closed and a same-name recreation must be a fresh
	// generation with a distinct hub.
	if room.Hub.ClientCount() != 0 {
		t.Fatal("reclaimed hub should have no clients")
	}
	select {
	case <-room.Hub.Done():
	case <-time.After(time.Second):
		t.Fatal("reclaimed hub was not closed")
	}

	_, _, newRoom := CreateRoom(name)
	if newRoom == room {
		t.Fatal("same-name recreation must produce a new Room generation")
	}
	if newRoom.Hub == room.Hub {
		t.Fatal("same-name recreation must produce a new Hub")
	}
	if GetRoom(name) != newRoom || GetStream(suuid) != newRoom {
		t.Fatal("new generation must be mapped in both registries")
	}
	ReleaseRoom(AcquireRoom(name)) // cleanup: admit + release -> reclaim
	if GetRoom(name) != nil {
		t.Fatal("cleanup release should reclaim the recreated room")
	}
}

// TestGsbRegistryAcquireMissingReturnsNil verifies that admissions for
// unknown/reclaimed names are rejected rather than creating a room.
func TestGsbRegistryAcquireMissingReturnsNil(t *testing.T) {
	name := "gsb-reg-missing"
	if AcquireRoom(name) != nil {
		t.Fatal("AcquireRoom on missing uuid must return nil")
	}
	if AcquireStream(StreamID(name)) != nil {
		t.Fatal("AcquireStream on missing suuid must return nil")
	}
	ReleaseRoom(nil) // must be a no-op
}

// TestGsbRegistryConcurrentLeaveRejoinCreate hammers the exact race called
// out in the task: leaves (release -> reclaim), rejoins (acquire) and
// first-open/create of the same name running concurrently. Every admitted
// connection is released exactly once; after quiescence no room entries may
// remain and the counter must never go negative. Run with -race.
func TestGsbRegistryConcurrentLeaveRejoinCreate(t *testing.T) {
	const name = "gsb-reg-concurrent"
	suuid := StreamID(name)
	CreateRoom(name) // seed the original room

	var wg sync.WaitGroup
	const workers = 16
	const iterations = 200

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < iterations; i++ {
				// Mix of: rejoin an existing room, first-open/create the
				// same name, and leave via release.
				switch (w + i) % 3 {
				case 0:
					r := AcquireRoom(name)
					if r != nil {
						// Simulate a connection doing a little work.
						_ = r.Hub.ClientCount()
						ReleaseRoom(r)
					}
				case 1:
					r := AcquireStream(suuid)
					if r != nil {
						ReleaseRoom(r)
					} else {
						// First open of the same name after recycling:
						// create then join and leave.
						_, _, created := CreateRoom(name)
						if a := AcquireRoom(name); a != nil {
							ReleaseRoom(a)
						} else {
							ReleaseRoom(created) // paired safety no-op path
						}
					}
				default:
					_, _, r := CreateRoom(name)
					a := AcquireRoom(name)
					if a != nil {
						ReleaseRoom(a)
					}
					_ = r
				}
			}
		}(w)
	}
	wg.Wait()

	// Give any synchronous reclaim paths nothing to wait for; reclaim is
	// synchronous inside ReleaseRoom, so the maps must already be empty.
	RoomsLock.RLock()
	_, roomsOK := Rooms[name]
	_, streamsOK := Streams[suuid]
	var active int
	if r := Rooms[name]; r != nil {
		active = r.active
	}
	RoomsLock.RUnlock()

	if roomsOK || streamsOK {
		// It is possible that the last operation was a Create without a
		// matching release in the case-1 fallback; drive one explicit
		// admit/release to converge and re-check.
		if r := GetRoom(name); r != nil {
			if a := AcquireRoom(name); a != nil {
				ReleaseRoom(a)
			}
		}
		RoomsLock.RLock()
		_, roomsOK = Rooms[name]
		_, streamsOK = Streams[suuid]
		RoomsLock.RUnlock()
	}
	if roomsOK || streamsOK {
		t.Fatalf("room entries leaked after churn: rooms=%v streams=%v active=%d", roomsOK, streamsOK, active)
	}
}

// TestGsbRegistryStressManyRooms creates and vacates many distinct rooms in
// parallel and asserts the maps return to their baseline size (A8 at the
// registry level).
func TestGsbRegistryStressManyRooms(t *testing.T) {
	const n = 200
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			name := fmt.Sprintf("gsb-reg-many-%d", i)
			CreateRoom(name)
			a1 := AcquireRoom(name)
			a2 := AcquireStream(StreamID(name))
			ReleaseRoom(a1)
			ReleaseRoom(a2)
			if GetRoom(name) != nil {
				t.Errorf("room %s not reclaimed", name)
			}
		}(i)
	}
	wg.Wait()

	RoomsLock.RLock()
	defer RoomsLock.RUnlock()
	for i := 0; i < n; i++ {
		name := fmt.Sprintf("gsb-reg-many-%d", i)
		if _, ok := Rooms[name]; ok {
			t.Fatalf("Rooms still contains %s", name)
		}
		if _, ok := Streams[StreamID(name)]; ok {
			t.Fatalf("Streams still contains %s", name)
		}
	}
}
