package network

import (
	"crypto/tls"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"github.com/kudoochui/kudos/log"
)

type WSServer struct {
	Addr        string
	MaxConnNum  int
	MaxMsgLen   uint32
	HTTPTimeout time.Duration
	// WriteTimeout bounds each framed write so a stalled peer cannot block
	// the single writer goroutine forever. <=0 means no deadline.
	WriteTimeout time.Duration
	CertFile     string
	KeyFile      string
	NewAgent     func(*WSConn) Agent

	// Listener optionally injects the TCP listener (mainly for tests that
	// bind port 0 and need to learn the assigned address). When nil, Start
	// creates a listener on Addr.
	Listener net.Listener

	ln      net.Listener
	handler *WSHandler
}

type WSHandler struct {
	maxConnNum      int
	pendingWriteNum int
	maxMsgLen       uint32
	writeTimeout    time.Duration
	newAgent        func(*WSConn) Agent
	upgrader        websocket.Upgrader
	conns           WebsocketConnSet
	mutexConns      sync.Mutex
	wg              sync.WaitGroup
	acceptClosed    int32 // atomic; 1 once StopAccept ran
}

func (handler *WSHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != "GET" {
		http.Error(w, "Method not allowed", 405)
		return
	}
	conn, err := handler.upgrader.Upgrade(w, r, nil)
	if err != nil {
		log.Debug("upgrade error: %v", err)
		return
	}
	conn.SetReadLimit(int64(handler.maxMsgLen))

	handler.wg.Add(1)
	defer handler.wg.Done()

	handler.mutexConns.Lock()
	// StopAccept has run (or the handler was torn down): reject the upgraded
	// connection instead of registering an agent for it.
	if handler.conns == nil || handler.acceptClosed == 1 {
		handler.mutexConns.Unlock()
		_ = conn.Close()
		return
	}
	if len(handler.conns) >= handler.maxConnNum {
		handler.mutexConns.Unlock()
		_ = conn.Close()
		log.Debug("too many connections")
		return
	}
	handler.conns[conn] = struct{}{}
	handler.mutexConns.Unlock()

	wsConn := newWSConn(conn, handler.pendingWriteNum, handler.maxMsgLen)
	wsConn.SetWriteTimeout(handler.writeTimeout)
	agent := handler.newAgent(wsConn)
	agent.Run()

	// cleanup (the agent's own OnClose is idempotent and performs session
	// table removal; this order mirrors the network-layer contract).
	wsConn.Close()
	handler.mutexConns.Lock()
	delete(handler.conns, conn)
	handler.mutexConns.Unlock()
	agent.OnClose()
}

func (server *WSServer) Start() {
	if server.MaxConnNum <= 0 {
		server.MaxConnNum = 100
		log.Warning("invalid MaxConnNum, reset to %v", server.MaxConnNum)
	}
	if server.MaxMsgLen <= 0 {
		server.MaxMsgLen = 4096
		log.Warning("invalid MaxMsgLen, reset to %v", server.MaxMsgLen)
	}
	if server.HTTPTimeout <= 0 {
		server.HTTPTimeout = 10 * time.Second
		log.Warning("invalid HTTPTimeout, reset to %v", server.HTTPTimeout)
	}
	if server.NewAgent == nil {
		log.Error("NewAgent must not be nil")
		return
	}

	ln := server.Listener
	if ln == nil {
		var err error
		ln, err = net.Listen("tcp", server.Addr)
		if err != nil {
			log.Error("ws listen %s: %v", server.Addr, err)
			return
		}
	}
	if server.CertFile != "" || server.KeyFile != "" {
		config := &tls.Config{}
		config.NextProtos = []string{"http/1.1"}

		var err error
		config.Certificates = make([]tls.Certificate, 1)
		config.Certificates[0], err = tls.LoadX509KeyPair(server.CertFile, server.KeyFile)
		if err != nil {
			log.Error("%v", err)
			return
		}

		ln = tls.NewListener(ln, config)
	}

	server.ln = ln
	server.Addr = ln.Addr().String()
	server.handler = &WSHandler{
		maxConnNum:   server.MaxConnNum,
		maxMsgLen:    server.MaxMsgLen,
		writeTimeout: server.WriteTimeout,
		newAgent:     server.NewAgent,
		conns:        make(WebsocketConnSet),
		upgrader: websocket.Upgrader{
			HandshakeTimeout: server.HTTPTimeout,
			CheckOrigin:      func(_ *http.Request) bool { return true },
		},
	}

	httpServer := &http.Server{
		Addr:           server.Addr,
		Handler:        server.handler,
		ReadTimeout:    server.HTTPTimeout,
		WriteTimeout:   server.HTTPTimeout,
		MaxHeaderBytes: 1024,
	}

	go func() {
		if err := httpServer.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Debug("websocket http serve: %v", err)
		}
	}()
}

// StopAccept is phase 1 of graceful shutdown: close the listening socket so
// no new TCP connections are accepted, and mark the handler so upgrades that
// raced past the listener are rejected immediately.
func (server *WSServer) StopAccept() {
	if server.ln != nil {
		_ = server.ln.Close()
	}
	if server.handler != nil {
		server.handler.mutexConns.Lock()
		server.handler.acceptClosed = 1
		server.handler.mutexConns.Unlock()
	}
}

// CloseConns closes every currently tracked websocket connection. This unblocks
// the per-connection read loops (and any in-flight write bounded by the write
// deadline), driving each agent through its disconnect/cleanup path.
func (server *WSServer) CloseConns() {
	if server.handler == nil {
		return
	}
	server.handler.mutexConns.Lock()
	conns := server.handler.conns
	server.handler.conns = nil
	server.handler.mutexConns.Unlock()

	for conn := range conns {
		_ = conn.Close()
	}
}

// WaitHandlers waits for all ServeHTTP goroutines (and thus all agent Run
// loops) to finish. A non-positive timeout waits unbounded (legacy behavior).
// It returns true if all handlers exited, false if the budget elapsed.
func (server *WSServer) WaitHandlers(timeout time.Duration) bool {
	if server.handler == nil {
		return true
	}
	if timeout <= 0 {
		server.handler.wg.Wait()
		return true
	}
	done := make(chan struct{})
	go func() {
		server.handler.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

// Close performs the full legacy shutdown sequence: stop accepting, close all
// connections and wait for handlers. Prefer the staged StopAccept / drain /
// CloseConns / WaitHandlers sequence from the connector when ordered drain
// is required.
func (server *WSServer) Close() {
	server.StopAccept()
	server.CloseConns()
	server.WaitHandlers(0)
}
