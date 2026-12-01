package chat

import (
	"sync"
	"testing"
	"time"
)

func gsbNewChatTestClient(h *Hub, buf int) *Client {
	return &Client{
		Hub:  h,
		Send: make(chan []byte, buf),
	}
}

// TestGsbHubBroadcastDeliversToClients verifies the happy-path fan-out and
// that the sender channel receives the broadcast message.
func TestGsbHubBroadcastDeliversToClients(t *testing.T) {
	h := NewHub()
	c1 := gsbNewChatTestClient(h, 16)
	c2 := gsbNewChatTestClient(h, 16)
	if !h.Register(c1) || !h.Register(c2) {
		t.Fatal("register failed on fresh hub")
	}
	if got := h.ClientCount(); got != 2 {
		t.Fatalf("ClientCount = %d, want 2", got)
	}

	h.Broadcast([]byte("hello"))

	for name, c := range map[string]*Client{"c1": c1, "c2": c2} {
		select {
		case msg := <-c.Send:
			if string(msg) != "hello" {
				t.Fatalf("%s got %q, want hello", name, msg)
			}
		case <-time.After(time.Second):
			t.Fatalf("%s did not receive broadcast", name)
		}
	}
}

// TestGsbHubCloseClosesSendExactlyOnce verifies that Close shuts down the
// hub, closes every Send channel (so writePump's receive unblocks with
// ok=false), and is idempotent without panicking.
func TestGsbHubCloseClosesSendExactlyOnce(t *testing.T) {
	h := NewHub()
	c := gsbNewChatTestClient(h, 16)
	h.Register(c)

	h.Close()
	h.Close() // must be a no-op

	select {
	case _, ok := <-c.Send:
		if ok {
			t.Fatal("Send channel should be closed after Hub.Close")
		}
	case <-time.After(time.Second):
		t.Fatal("Send channel was not closed")
	}

	if h.Register(gsbNewChatTestClient(h, 1)) {
		t.Fatal("Register must fail after Close")
	}
	h.Broadcast([]byte("after-close")) // must not panic
}

// TestGsbHubUnregisterClosesSendOnce verifies unregister + repeated
// unregister (e.g. readPump defer after broadcast eviction) never closes
// the channel twice.
func TestGsbHubUnregisterClosesSendOnce(t *testing.T) {
	h := NewHub()
	c := gsbNewChatTestClient(h, 16)
	h.Register(c)

	h.Unregister(c)
	h.Unregister(c) // idempotent

	select {
	case _, ok := <-c.Send:
		if ok {
			t.Fatal("Send should be closed after Unregister")
		}
	case <-time.After(time.Second):
		t.Fatal("Send was not closed by Unregister")
	}
	if h.ClientCount() != 0 {
		t.Fatalf("ClientCount = %d, want 0", h.ClientCount())
	}
}

// TestGsbHubSlowConsumerEvicted verifies a full Send buffer causes eviction
// and channel closure instead of blocking the broadcaster.
func TestGsbHubSlowConsumerEvicted(t *testing.T) {
	h := NewHub()
	c := gsbNewChatTestClient(h, 1)
	h.Register(c)
	c.Send <- []byte("queued") // fill the single slot

	done := make(chan struct{})
	go func() {
		h.Broadcast([]byte("overflow"))
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Broadcast blocked on a slow consumer")
	}

	if h.ClientCount() != 0 {
		t.Fatal("slow consumer should be evicted")
	}
	// The channel may still hold the originally queued message; draining
	// it must eventually report the channel closed.
	deadline := time.After(time.Second)
	for {
		select {
		case _, ok := <-c.Send:
			if !ok {
				return
			}
		case <-deadline:
			t.Fatal("evicted client Send was not closed")
		}
	}
}

// TestGsbHubConcurrentLifecycle hammers register/unregister/broadcast/close
// under the race detector to prove there is no send-on-closed-channel or
// double-close panic.
func TestGsbHubConcurrentLifecycle(t *testing.T) {
	for round := 0; round < 20; round++ {
		h := NewHub()
		var wg sync.WaitGroup

		stop := make(chan struct{})
		// Broadcaster.
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					h.Broadcast([]byte("msg"))
				}
			}
		}()

		// Client churners: each registers a client, broadcasts a little,
		// then unregisters (which closes Send).
		for i := 0; i < 8; i++ {
			wg.Add(1)
			go func(i int) {
				defer wg.Done()
				for j := 0; j < 25; j++ {
					c := gsbNewChatTestClient(h, 8)
					if !h.Register(c) {
						return
					}
					h.Broadcast([]byte("x"))
					// Drain occasionally so channels do not fill.
					select {
					case <-c.Send:
					default:
					}
					h.Unregister(c)
				}
			}(i)
		}

		time.Sleep(20 * time.Millisecond)
		close(stop)
		h.Close()
		wg.Wait()
	}
}
