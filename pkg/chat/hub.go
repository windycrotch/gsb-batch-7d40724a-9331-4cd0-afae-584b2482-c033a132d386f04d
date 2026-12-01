package chat

import "sync"

// Hub fans chat messages out to the clients attached to one room generation.
//
// The hub owns its client set and its lifecycle. Unlike the original
// channel/actor implementation, all state is guarded by mu so that
// registration, unregistration, broadcast and Close can run concurrently
// without sending on a closed Send channel or closing it twice.
type Hub struct {
	mu      sync.Mutex
	clients map[*Client]struct{}
	closed  bool
	done    chan struct{}
	once    sync.Once
}

func NewHub() *Hub {
	return &Hub{
		clients: make(map[*Client]struct{}),
		done:    make(chan struct{}),
	}
}

// Done is closed once the hub has been shut down (room reclaimed).
func (h *Hub) Done() <-chan struct{} {
	return h.done
}

// Run preserves the original hub actor entry point for compatibility with
// existing callers and test scaffolding. The mutex-based hub coordinates
// registration/unregistration/broadcast directly and has no event loop; Run
// simply blocks until the hub is closed (room reclamation).
func (h *Hub) Run() {
	<-h.done
}

// Register attaches a client to the hub. It returns false when the hub has
// already been closed, in which case the caller must not start the pumps.
func (h *Hub) Register(c *Client) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return false
	}
	h.clients[c] = struct{}{}
	return true
}

// Unregister detaches a client and closes its Send channel exactly once.
// It is safe to call repeatedly and concurrently with Broadcast/Close.
func (h *Hub) Unregister(c *Client) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.removeLocked(c)
}

func (h *Hub) removeLocked(c *Client) {
	if _, ok := h.clients[c]; !ok {
		return
	}
	delete(h.clients, c)
	c.closeSend()
}

// Broadcast delivers one message to every currently registered client.
// A client whose send buffer is full is treated as a slow/dead consumer:
// it is unregistered and its Send channel is closed exactly once.
//
// The non-blocking channel send happens while holding h.mu; every close of
// a Send channel also happens under h.mu (via closeSend's sync.Once), so a
// broadcast can never send on a channel that is being closed.
func (h *Hub) Broadcast(message []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return
	}
	for c := range h.clients {
		select {
		case c.Send <- message:
		default:
			h.removeLocked(c)
		}
	}
}

// ClientCount returns the number of currently registered chat clients.
func (h *Hub) ClientCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.clients)
}

// Close shuts the hub down and closes every client Send channel exactly
// once. After Close, Register returns false and Broadcast is a no-op.
// Close is idempotent.
func (h *Hub) Close() {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return
	}
	h.closed = true
	for c := range h.clients {
		c.closeSend()
	}
	h.clients = make(map[*Client]struct{})
	h.mu.Unlock()

	h.once.Do(func() {
		close(h.done)
	})
}
