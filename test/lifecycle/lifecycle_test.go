// Package lifecycle_test drives the real HTTP/WebSocket server through the
// A1-A8 acceptance flows: vacancy reclamation, not-found pages, stream
// no-stream state, chat isolation across same-name rebuilds, concurrent
// leave/rejoin/create churn and map cleanup.
//
// By default the server is started in-process on an ephemeral loopback
// listener. Set GSB_E2E_BASE (e.g. http://127.0.0.1:18080) to run the same
// script against a separately built and started binary (A7 style); in that
// mode white-box map/hub assertions are skipped.
package lifecycle_test

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"v/internal/server"
	"v/pkg/chat"
	"v/pkg/webrtc"

	"github.com/fasthttp/websocket"
)

type gsbEnv struct {
	base     string
	external bool
	cleanup  func()
	http     *http.Client
	noFollow *http.Client
}

func gsbStartEnv(t *testing.T) *gsbEnv {
	t.Helper()

	if base := strings.TrimRight(os.Getenv("GSB_E2E_BASE"), "/"); base != "" {
		return &gsbEnv{
			base:     base,
			external: true,
			cleanup:  func() {},
			http:     &http.Client{Timeout: 10 * time.Second},
			noFollow: &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			}},
		}
	}

	_, thisFile, _, _ := runtime.Caller(0)
	repoRoot := filepath.Clean(filepath.Join(filepath.Dir(thisFile), "..", ".."))
	t.Setenv("VIEWS_DIR", filepath.Join(repoRoot, "views"))
	t.Setenv("ASSETS_DIR", filepath.Join(repoRoot, "assets"))

	app := server.NewApp()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = app.Listener(ln) }()

	// Wait for the listener to accept.
	base := "http://" + ln.Addr().String()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if resp, err := http.Get(base + "/"); err == nil {
			resp.Body.Close()
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	return &gsbEnv{
		base:     base,
		external: false,
		cleanup: func() {
			// Release idle keep-alive connections so the server shutdown
			// does not wait on them; bound Shutdown itself and close the
			// listener regardless.
			http.DefaultTransport.(*http.Transport).CloseIdleConnections()
			appDone := make(chan struct{})
			go func() {
				_ = app.Shutdown()
				close(appDone)
			}()
			select {
			case <-appDone:
			case <-time.After(3 * time.Second):
			}
			_ = ln.Close()
		},
		http: &http.Client{Timeout: 10 * time.Second},
		noFollow: &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		}},
	}
}

func (e *gsbEnv) wsURL(path string) string {
	return strings.Replace(e.base, "http://", "ws://", 1) + path
}

func gsbStreamID(uuid string) string {
	sum := sha256.Sum256([]byte(uuid))
	return hex.EncodeToString(sum[:])
}

func gsbGetPage(t *testing.T, e *gsbEnv, path string) (int, string) {
	t.Helper()
	resp, err := e.http.Get(e.base + path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}

func gsbCreateRoom(t *testing.T, e *gsbEnv, named string) string {
	t.Helper()
	path := "/room/create"
	if named != "" {
		path += "?uuid=" + named
	}
	resp, err := e.noFollow.Get(e.base + path)
	if err != nil {
		t.Fatalf("GET %s: %v", path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusFound {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("create %s: status=%d body=%s", path, resp.StatusCode, body)
	}
	loc := resp.Header.Get("Location")
	if loc == "" {
		t.Fatal("create redirect missing Location")
	}
	uuid := strings.TrimPrefix(loc, "/room/")
	if uuid == "" || strings.Contains(uuid, "/") {
		t.Fatalf("unexpected redirect location %q", loc)
	}
	return uuid
}

func gsbDialWS(t *testing.T, e *gsbEnv, path string) *websocket.Conn {
	t.Helper()
	d := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	c, resp, err := d.Dial(e.wsURL(path), nil)
	if err != nil {
		if resp != nil {
			body, _ := io.ReadAll(resp.Body)
			t.Fatalf("dial %s: %v (HTTP %d: %s)", path, err, resp.StatusCode, body)
		}
		t.Fatalf("dial %s: %v", path, err)
	}
	return c
}

func gsbDialWSExpectStatus(t *testing.T, e *gsbEnv, path string, wantStatus int) {
	t.Helper()
	d := websocket.Dialer{HandshakeTimeout: 5 * time.Second}
	c, resp, err := d.Dial(e.wsURL(path), nil)
	if c != nil {
		_ = c.Close()
	}
	if err == nil {
		t.Fatalf("dial %s: expected failure, got connection", path)
	}
	if resp == nil {
		t.Fatalf("dial %s: expected HTTP %d handshake rejection, got transport error: %v", path, wantStatus, err)
	}
	if resp.StatusCode != wantStatus {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("dial %s: status=%d want %d body=%s", path, resp.StatusCode, wantStatus, body)
	}
}

func gsbCloseWS(c *websocket.Conn) {
	_ = c.WriteControl(websocket.CloseMessage, websocket.FormatCloseMessage(websocket.CloseNormalClosure, "bye"), time.Now().Add(time.Second))
	_ = c.Close()
}

// gsbDrain reads and discards messages until the connection closes; used for
// the signaling socket that the server pushes offers on.
func gsbDrainWS(c *websocket.Conn) {
	for {
		if _, _, err := c.ReadMessage(); err != nil {
			return
		}
	}
}

func gsbWaitForContains(t *testing.T, c *websocket.Conn, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var buf strings.Builder
	for time.Now().Before(deadline) {
		_ = c.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		_, data, err := c.ReadMessage()
		if err != nil {
			if websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway, websocket.ClosePolicyViolation) {
				t.Fatalf("chat connection closed while waiting for %q: %v", want, err)
			}
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				continue
			}
			t.Fatalf("read while waiting for %q: %v", want, err)
		}
		buf.Write(data)
		if strings.Contains(buf.String(), want) {
			return
		}
	}
	t.Fatalf("did not receive %q within %s; accumulated=%q", want, timeout, buf.String())
}

func gsbAssertNoMessageFor(t *testing.T, c *websocket.Conn, forbidden string, wait time.Duration) {
	t.Helper()
	_ = c.SetReadDeadline(time.Now().Add(wait))
	_, data, err := c.ReadMessage()
	if err == nil && strings.Contains(string(data), forbidden) {
		t.Fatalf("received forbidden message %q", forbidden)
	}
}

// gsbPollRoomGone polls the room page until it reports the not-found state.
func gsbPollRoomGone(t *testing.T, e *gsbEnv, uuid string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var lastStatus int
	var lastBody string
	for time.Now().Before(deadline) {
		lastStatus, lastBody = gsbGetPage(t, e, "/room/"+uuid)
		if lastStatus == http.StatusNotFound && strings.Contains(lastBody, `id="noroom"`) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("room %s not reclaimed: last status=%d body contains noroom=%v", uuid, lastStatus, strings.Contains(lastBody, `id="noroom"`))
}

func gsbPollStreamNoStream(t *testing.T, e *gsbEnv, suuid string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var lastBody string
	for time.Now().Before(deadline) {
		_, body := gsbGetPage(t, e, "/stream/"+suuid)
		lastBody = body
		if strings.Contains(body, `id="nostream"`) && strings.Contains(body, `data-nostream="true"`) {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("stream %s did not reach NoStream state; body=%s", suuid, gsbTruncate(lastBody, 300))
}

func gsbTruncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}

func gsbAssertMapsEmpty(t *testing.T, uuid, suuid string) {
	t.Helper()
	webrtc.RoomsLock.RLock()
	room := webrtc.Rooms[uuid]
	stream := webrtc.Streams[suuid]
	webrtc.RoomsLock.RUnlock()
	if room != nil {
		t.Fatalf("Rooms[%s] still present (active=%d)", uuid, webrtc.ActiveConnections(room))
	}
	if stream != nil {
		t.Fatalf("Streams[%s] still present", suuid)
	}
}

func TestGsbRoomLifecycleE2E(t *testing.T) {
	e := gsbStartEnv(t)
	defer e.cleanup()

	// ------------------------------------------------------------------
	// A1 + A8(basic): create room, open participant + chat connections,
	// exchange chat, close everything, then verify reclamation and the
	// not-exist page/stream state.
	// ------------------------------------------------------------------
	t.Run("A1_reclaim_after_all_connections_leave", func(t *testing.T) {
		uuid := fmt.Sprintf("gsb-e2e-a1-%d", time.Now().UnixNano())
		suuid := gsbStreamID(uuid)

		created := gsbCreateRoom(t, e, uuid)
		if created != uuid {
			t.Fatalf("created uuid = %q, want %q", created, uuid)
		}

		status, body := gsbGetPage(t, e, "/room/"+uuid)
		if status != http.StatusOK || !strings.Contains(body, "RoomWebsocketAddr") || !strings.Contains(body, "/javascript/peer.js") {
			t.Fatalf("room page should render join UI: status=%d", status)
		}
		if strings.Contains(body, `id="noroom"`) {
			t.Fatal("fresh room must not render NoRoom branch")
		}

		status, sbody := gsbGetPage(t, e, "/stream/"+suuid)
		if status != http.StatusOK || !strings.Contains(sbody, "StreamWebsocketAddr") || strings.Contains(sbody, `id="nostream"`) {
			t.Fatalf("live stream page should render player UI: status=%d", status)
		}

		chatA := gsbDialWS(t, e, fmt.Sprintf("/room/%s/chat/websocket", uuid))
		chatB := gsbDialWS(t, e, fmt.Sprintf("/room/%s/chat/websocket", uuid))
		peer := gsbDialWS(t, e, fmt.Sprintf("/room/%s/websocket", uuid))
		go gsbDrainWS(peer)

		marker := "A1-CHAT-MARKER"
		if err := chatA.WriteMessage(websocket.TextMessage, []byte(marker)); err != nil {
			t.Fatalf("send chat: %v", err)
		}
		gsbWaitForContains(t, chatB, marker, 5*time.Second)

		// Close every connection.
		gsbCloseWS(chatA)
		gsbCloseWS(chatB)
		gsbCloseWS(peer)

		gsbPollRoomGone(t, e, uuid)
		gsbPollStreamNoStream(t, e, suuid)

		// The room page must now be an explicit 404 not-found result and
		// must not embed usable WebSocket addresses.
		status, body = gsbGetPage(t, e, "/room/"+uuid)
		if status != http.StatusNotFound {
			t.Fatalf("reclaimed room page status = %d, want 404", status)
		}
		if strings.Contains(body, "RoomWebsocketAddr") || strings.Contains(body, "/javascript/peer.js") {
			t.Fatal("reclaimed room page must not contain join WebSocket addresses or scripts")
		}

		// WebSocket handshakes for the dead room are rejected at HTTP.
		gsbDialWSExpectStatus(t, e, fmt.Sprintf("/room/%s/chat/websocket", uuid), http.StatusNotFound)
		gsbDialWSExpectStatus(t, e, fmt.Sprintf("/room/%s/websocket", uuid), http.StatusNotFound)
		gsbDialWSExpectStatus(t, e, fmt.Sprintf("/room/%s/viewer/websocket", uuid), http.StatusNotFound)
		gsbDialWSExpectStatus(t, e, fmt.Sprintf("/stream/%s/websocket", suuid), http.StatusNotFound)
		gsbDialWSExpectStatus(t, e, fmt.Sprintf("/stream/%s/chat/websocket", suuid), http.StatusNotFound)
		gsbDialWSExpectStatus(t, e, fmt.Sprintf("/stream/%s/viewer/websocket", suuid), http.StatusNotFound)

		if !e.external {
			gsbAssertMapsEmpty(t, uuid, suuid)
		}
	})

	// ------------------------------------------------------------------
	// A2: a stream link that never existed (or was recycled) shows the
	// explicit NoStream state with no usable stream WebSocket address.
	// ------------------------------------------------------------------
	t.Run("A2_stream_no_stream_state", func(t *testing.T) {
		suuid := gsbStreamID(fmt.Sprintf("gsb-e2e-missing-%d", time.Now().UnixNano()))
		status, body := gsbGetPage(t, e, "/stream/"+suuid)
		if status != http.StatusOK {
			t.Fatalf("stream page status = %d, want 200 (explicit state page)", status)
		}
		if !strings.Contains(body, `id="nostream"`) || !strings.Contains(body, `data-nostream="true"`) {
			t.Fatal("stream page missing NoStream marker")
		}
		if strings.Contains(body, "StreamWebsocketAddr") || strings.Contains(body, "/javascript/stream.js") {
			t.Fatal("NoStream page must not expose live stream WebSocket addresses")
		}

		uuid := fmt.Sprintf("gsb-e2e-no-room-%d", time.Now().UnixNano())
		status, body = gsbGetPage(t, e, "/room/"+uuid)
		if status != http.StatusNotFound || !strings.Contains(body, `id="noroom"`) {
			t.Fatalf("unknown room page should be 404 NoRoom, got status=%d", status)
		}
	})

	// ------------------------------------------------------------------
	// A3: with a participant signaling connection still alive, all chat
	// connections leaving must NOT reclaim the room; a reopened chat can
	// join and exchange messages.
	// ------------------------------------------------------------------
	t.Run("A3_participant_keeps_room_while_chat_restarts", func(t *testing.T) {
		uuid := fmt.Sprintf("gsb-e2e-a3-%d", time.Now().UnixNano())
		suuid := gsbStreamID(uuid)
		gsbCreateRoom(t, e, uuid)

		peer := gsbDialWS(t, e, fmt.Sprintf("/room/%s/websocket", uuid))
		go gsbDrainWS(peer)

		c1 := gsbDialWS(t, e, fmt.Sprintf("/room/%s/chat/websocket", uuid))
		c2 := gsbDialWS(t, e, fmt.Sprintf("/room/%s/chat/websocket", uuid))
		_ = c1.WriteMessage(websocket.TextMessage, []byte("A3-before-close"))
		gsbWaitForContains(t, c2, "A3-before-close", 5*time.Second)
		gsbCloseWS(c1)
		gsbCloseWS(c2)

		// Give the server a moment to process chat unregistration; the
		// surviving participant must keep the room mapped.
		time.Sleep(300 * time.Millisecond)
		if status, _ := gsbGetPage(t, e, "/room/"+uuid); status != http.StatusOK {
			t.Fatalf("room must remain alive with participant connection: status=%d", status)
		}
		if !e.external {
			webrtc.RoomsLock.RLock()
			room := webrtc.Rooms[uuid]
			webrtc.RoomsLock.RUnlock()
			if room == nil {
				t.Fatal("room was reclaimed while participant WS was alive")
			}
		}

		c3 := gsbDialWS(t, e, fmt.Sprintf("/room/%s/chat/websocket", uuid))
		c4 := gsbDialWS(t, e, fmt.Sprintf("/room/%s/chat/websocket", uuid))
		_ = c3.WriteMessage(websocket.TextMessage, []byte("A3-after-restart"))
		gsbWaitForContains(t, c4, "A3-after-restart", 5*time.Second)
		gsbCloseWS(c3)
		gsbCloseWS(c4)

		gsbCloseWS(peer)
		gsbPollRoomGone(t, e, uuid)
		gsbPollStreamNoStream(t, e, suuid)
		if !e.external {
			gsbAssertMapsEmpty(t, uuid, suuid)
		}
	})

	// ------------------------------------------------------------------
	// A4 + A6: recycle a named room, recreate the SAME name, and prove
	// chat traffic is isolated to the new generation; broadcasting on the
	// old hub after reclaim never panics.
	// ------------------------------------------------------------------
	t.Run("A4_same_name_rebuild_chat_isolation", func(t *testing.T) {
		uuid := fmt.Sprintf("gsb-e2e-a4-%d", time.Now().UnixNano())
		suuid := gsbStreamID(uuid)
		gsbCreateRoom(t, e, uuid)

		var oldHub *chat.Hub
		if !e.external {
			webrtc.RoomsLock.RLock()
			oldRoom := webrtc.Rooms[uuid]
			webrtc.RoomsLock.RUnlock()
			if oldRoom == nil {
				t.Fatal("seed room missing")
			}
			oldHub = oldRoom.Hub
		}

		oldChat := gsbDialWS(t, e, fmt.Sprintf("/room/%s/chat/websocket", uuid))
		_ = oldChat.WriteMessage(websocket.TextMessage, []byte("OLD-SECRET-MARKER"))
		// Drain the echo so the socket buffer stays clear.
		_ = oldChat.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
		_, _, _ = oldChat.ReadMessage()
		gsbCloseWS(oldChat)

		gsbPollRoomGone(t, e, uuid)
		gsbPollStreamNoStream(t, e, suuid)
		if !e.external {
			gsbAssertMapsEmpty(t, uuid, suuid)
			select {
			case <-oldHub.Done():
			case <-time.After(2 * time.Second):
				t.Fatal("old hub was not closed after reclaim")
			}
			// A6: broadcasting into a reclaimed hub must not panic.
			oldHub.Broadcast([]byte("OLD-AFTER-RECLAIM"))
			oldHub.Close()
		}

		// Recreate the same room name.
		recreated := gsbCreateRoom(t, e, uuid)
		if recreated != uuid {
			t.Fatalf("recreate returned %q", recreated)
		}
		if !e.external {
			webrtc.RoomsLock.RLock()
			newRoom := webrtc.Rooms[uuid]
			webrtc.RoomsLock.RUnlock()
			if newRoom == nil || newRoom.Hub == oldHub {
				t.Fatal("same-name rebuild must use a fresh Room/Hub generation")
			}
		}

		n1 := gsbDialWS(t, e, fmt.Sprintf("/room/%s/chat/websocket", uuid))
		n2 := gsbDialWS(t, e, fmt.Sprintf("/room/%s/chat/websocket", uuid))
		_ = n1.WriteMessage(websocket.TextMessage, []byte("NEW-ONLY-MARKER"))
		gsbWaitForContains(t, n2, "NEW-ONLY-MARKER", 5*time.Second)
		// No residual old-room message may arrive on the new chat.
		gsbAssertNoMessageFor(t, n2, "OLD-SECRET-MARKER", 800*time.Millisecond)
		gsbAssertNoMessageFor(t, n2, "OLD-AFTER-RECLAIM", 300*time.Millisecond)

		gsbCloseWS(n1)
		gsbCloseWS(n2)
		gsbPollRoomGone(t, e, uuid)
		if !e.external {
			gsbAssertMapsEmpty(t, uuid, suuid)
		}
	})

	// ------------------------------------------------------------------
	// A5 + A8(e2e): concurrent leave / rejoin / same-name create churn.
	// Every successfully dialed socket is closed; every create is followed
	// by a connection so refcounts balance. At quiescence the maps are
	// empty and the room page reports gone.
	// ------------------------------------------------------------------
	t.Run("A5_concurrent_leave_rejoin_create", func(t *testing.T) {
		uuid := fmt.Sprintf("gsb-e2e-a5-%d", time.Now().UnixNano())
		suuid := gsbStreamID(uuid)
		gsbCreateRoom(t, e, uuid)

		var mu sync.Mutex
		var failures []string
		addFailure := func(format string, args ...interface{}) {
			mu.Lock()
			defer mu.Unlock()
			failures = append(failures, fmt.Sprintf(format, args...))
		}

		stop := make(chan struct{})
		var wg sync.WaitGroup
		for w := 0; w < 12; w++ {
			wg.Add(1)
			go func(w int) {
				defer wg.Done()
				for {
					select {
					case <-stop:
						return
					default:
					}
					switch (w + int(time.Now().UnixNano())) % 4 {
					case 0, 1:
						// Probe the room page: 200 (alive) or 404
						// (reclaimed) are both valid outcomes.
						status, errBody := gsbGetPageNoFatal(e, "/room/"+uuid)
						if status != http.StatusOK && status != http.StatusNotFound {
							addFailure("unexpected room page status %d: %s", status, gsbTruncate(errBody, 200))
							return
						}
					case 2:
						// Rejoin attempt: dial chat; either enter the live
						// room or get a 404 handshake. Never hang.
						d := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
						c, resp, err := d.Dial(e.wsURL(fmt.Sprintf("/room/%s/chat/websocket", uuid)), nil)
						if err == nil && c != nil {
							gsbCloseWS(c)
						} else if resp != nil && resp.StatusCode != http.StatusNotFound {
							addFailure("chat dial status %d err=%v", resp.StatusCode, err)
						}
					default:
						// Same-name (re)create followed immediately by a
						// chat connection that leaves again.
						if _, err := e.noFollow.Get(e.base + "/room/create?uuid=" + uuid); err != nil {
							addFailure("create: %v", err)
							return
						}
						d := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
						c, _, err := d.Dial(e.wsURL(fmt.Sprintf("/room/%s/chat/websocket", uuid)), nil)
						if err == nil && c != nil {
							gsbCloseWS(c)
						}
					}
				}
			}(w)
		}

		time.Sleep(2500 * time.Millisecond)
		close(stop)
		wg.Wait()

		if len(failures) > 0 {
			t.Fatalf("concurrent churn failures: %s", strings.Join(failures, "; "))
		}

		// Converge: one admit/release pair guarantees the final vacant
		// generation is reclaimed if the churn left it at zero refs.
		if !e.external {
			deadline := time.Now().Add(5 * time.Second)
			for time.Now().Before(deadline) {
				webrtc.RoomsLock.RLock()
				_, okR := webrtc.Rooms[uuid]
				_, okS := webrtc.Streams[suuid]
				webrtc.RoomsLock.RUnlock()
				if !okR && !okS {
					break
				}
				if r := webrtc.GetRoom(uuid); r != nil {
					if a := webrtc.AcquireRoom(uuid); a != nil {
						webrtc.ReleaseRoom(a)
					}
				}
				time.Sleep(20 * time.Millisecond)
			}
			gsbAssertMapsEmpty(t, uuid, suuid)
		} else {
			gsbPollRoomGone(t, e, uuid)
		}
	})

	// ------------------------------------------------------------------
	// A8: many create/connect/leave cycles leave no room entries behind
	// and every recycled link reports gone.
	// ------------------------------------------------------------------
	t.Run("A8_many_cycles_no_residue", func(t *testing.T) {
		const cycles = 25
		for i := 0; i < cycles; i++ {
			uuid := fmt.Sprintf("gsb-e2e-a8-%d-%d", time.Now().UnixNano(), i)
			suuid := gsbStreamID(uuid)
			gsbCreateRoom(t, e, uuid)

			c1 := gsbDialWS(t, e, fmt.Sprintf("/room/%s/chat/websocket", uuid))
			c2 := gsbDialWS(t, e, fmt.Sprintf("/stream/%s/chat/websocket", suuid))
			peer := gsbDialWS(t, e, fmt.Sprintf("/room/%s/viewer/websocket", uuid))
			go gsbDrainWS(peer)
			_ = c1.WriteMessage(websocket.TextMessage, []byte("cycle"))
			gsbWaitForContains(t, c2, "cycle", 5*time.Second)

			gsbCloseWS(c1)
			gsbCloseWS(c2)
			gsbCloseWS(peer)

			gsbPollRoomGone(t, e, uuid)
			gsbPollStreamNoStream(t, e, suuid)
			if !e.external {
				gsbAssertMapsEmpty(t, uuid, suuid)
			}
		}
	})
}

// gsbGetPageNoFatal is like gsbGetPage but returns the status without
// failing the test, for use inside concurrent churn goroutines.
func gsbGetPageNoFatal(e *gsbEnv, path string) (int, string) {
	resp, err := e.http.Get(e.base + path)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(body)
}
