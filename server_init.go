/*
File:    server_init.go
Version: 1.34.0 (Split)
Last Updated: 30-Nov-2026 12:33 CET

Description:
  Listener initialization and OS binding orchestration for UDP, TCP, DoT,
  DoH, DoH3, and DoQ.

Changes:
  1.34.0 - [OPTIMIZE/DEDUP] Extracted `closeOnShutdown`, `listenLimitedTCP`,
           `startStreamDNSServer` (unifying TCP and DoT server setup), and
           `serveWellKnownECH` (unifying `origin-svcb` and `ech` endpoints),
           and wired `addrMatchesIPVersion` into `filterListeners`.
  1.33.0 - [CRITICAL/SECURITY] Restricted Web UI HTTP multiplexing on DoH/DoH3
           listeners strictly to addresses also listed in `webui.listen_https`.
  1.32.0 - [CRITICAL/FIX] Separated `handshakeTimeout` (5s) from `idleTimeout`
           (15s) on `tlsHandshakeListener`.
  1.31.0 - [CRITICAL/FIX] Fixed idle connection timeout in `ensureHandshake`
           and added security headers to `.well-known` endpoints.
  1.30.0 - [CRITICAL/FIX] Set 5-second initial read deadline in `keepAliveListener`.
  1.29.0 - [CRITICAL/FIX] Cleaned up `keepAliveListener` wrapper.
  1.28.0 - [CRITICAL/FIX] Initial socket deadline management.
  1.27.0 - [CRITICAL/FIX] Fixed idle connection timeout in `tlsHandshakeConn`.
  1.26.0 - [CRITICAL/FIX] Triggered `ensureHandshake` inside `ConnectionState`.
  1.25.0 - [CRITICAL/FIX] Fixed socket deadline lifecycle.
*/

package main

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/miekg/dns"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"golang.org/x/net/netutil"
)

var (
	shutdownCh   = make(chan struct{})
	shutdownOnce sync.Once
)

func Shutdown() {
	shutdownOnce.Do(func() {
		close(shutdownCh)
	})
}

func closeOnShutdown(closeFn func()) func() {
	served := make(chan struct{})
	go func() {
		select {
		case <-shutdownCh:
			closeFn()
		case <-served:
		}
	}()
	return func() { close(served) }
}

func sameListenAddr(a, b string) bool {
	a, b = strings.TrimSpace(a), strings.TrimSpace(b)
	if a == b {
		return true
	}
	h1, p1, err1 := net.SplitHostPort(a)
	h2, p2, err2 := net.SplitHostPort(b)
	if err1 != nil || err2 != nil || p1 != p2 {
		return false
	}
	if strings.EqualFold(h1, h2) {
		return true
	}
	ip1, e1 := netip.ParseAddr(h1)
	ip2, e2 := netip.ParseAddr(h2)
	return e1 == nil && e2 == nil && ip1.Unmap() == ip2.Unmap()
}

// ---------------------------------------------------------------------------
// Hardened TCP / TLS Listener Wrappers
// ---------------------------------------------------------------------------

type keepAliveListener struct {
	net.Listener
}

func (kl *keepAliveListener) Accept() (net.Conn, error) {
	c, err := kl.Listener.Accept()
	if err != nil {
		return nil, err
	}
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetKeepAlive(true)
		_ = tc.SetKeepAlivePeriod(15 * time.Second)
	}
	_ = c.SetReadDeadline(time.Now().Add(5 * time.Second))
	return c, nil
}

func listenLimitedTCP(proto, addr string, attempt, maxConns int) (net.Listener, error) {
	l, err := net.Listen("tcp", addr)
	if err != nil {
		if attempt == 0 {
			log.Fatalf("[FATAL] %s listen failed on %s: %v", proto, addr, err)
		}
		return nil, fmt.Errorf("rebind: %w", err)
	}
	return &keepAliveListener{Listener: netutil.LimitListener(l, maxConns)}, nil
}

type tlsHandshakeConn struct {
	*tls.Conn
	timeout       time.Duration
	idleTimeout   time.Duration
	hsOnce        sync.Once
	hsDone        atomic.Bool
	hsErr         error
	mu            sync.Mutex
	readDeadline  time.Time
	writeDeadline time.Time
}

func (tc *tlsHandshakeConn) ensureHandshake() error {
	tc.hsOnce.Do(func() {
		_ = tc.Conn.SetDeadline(time.Now().Add(tc.timeout))
		ctx, cancel := context.WithTimeout(context.Background(), tc.timeout)
		defer cancel()
		tc.hsErr = tc.Conn.HandshakeContext(ctx)
		if tc.hsErr == nil {
			tc.mu.Lock()
			rd, wd := tc.readDeadline, tc.writeDeadline
			if rd.IsZero() {
				idle := tc.idleTimeout
				if idle <= 0 {
					idle = tc.timeout
				}
				rd = time.Now().Add(idle)
			}
			_ = tc.Conn.SetReadDeadline(rd)
			_ = tc.Conn.SetWriteDeadline(wd)
			tc.hsDone.Store(true)
			tc.mu.Unlock()
		}
	})
	return tc.hsErr
}

func (tc *tlsHandshakeConn) Read(b []byte) (int, error) {
	if !tc.hsDone.Load() {
		if err := tc.ensureHandshake(); err != nil {
			return 0, err
		}
	}
	return tc.Conn.Read(b)
}

func (tc *tlsHandshakeConn) Write(b []byte) (int, error) {
	if !tc.hsDone.Load() {
		if err := tc.ensureHandshake(); err != nil {
			return 0, err
		}
	}
	return tc.Conn.Write(b)
}

func (tc *tlsHandshakeConn) SetDeadline(t time.Time) error {
	tc.mu.Lock()
	tc.readDeadline, tc.writeDeadline = t, t
	var err error
	if tc.hsDone.Load() {
		err = tc.Conn.SetDeadline(t)
	}
	tc.mu.Unlock()
	return err
}

func (tc *tlsHandshakeConn) SetReadDeadline(t time.Time) error {
	tc.mu.Lock()
	tc.readDeadline = t
	var err error
	if tc.hsDone.Load() {
		err = tc.Conn.SetReadDeadline(t)
	}
	tc.mu.Unlock()
	return err
}

func (tc *tlsHandshakeConn) SetWriteDeadline(t time.Time) error {
	tc.mu.Lock()
	tc.writeDeadline = t
	var err error
	if tc.hsDone.Load() {
		err = tc.Conn.SetWriteDeadline(t)
	}
	tc.mu.Unlock()
	return err
}

func (tc *tlsHandshakeConn) ConnectionState() tls.ConnectionState {
	if !tc.hsDone.Load() {
		_ = tc.ensureHandshake()
	}
	return tc.Conn.ConnectionState()
}

type tlsHandshakeListener struct {
	net.Listener
	tlsConfig   *tls.Config
	timeout     time.Duration
	idleTimeout time.Duration
}

func (tl *tlsHandshakeListener) Accept() (net.Conn, error) {
	c, err := tl.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &tlsHandshakeConn{
		Conn:        tls.Server(c, tl.tlsConfig),
		timeout:     tl.timeout,
		idleTimeout: tl.idleTimeout,
	}, nil
}

func isShuttingDown() bool {
	select {
	case <-shutdownCh:
		return true
	default:
		return false
	}
}

func listenerBackoff(n int) time.Duration {
	shift := min(max(n, 1)-1, 5)
	return min(time.Duration(1<<uint(shift))*time.Second, 30*time.Second)
}

func superviseListener(proto, addr string, serve func(attempt int) error) {
	const maxRestarts = 10

	for attempt := 0; ; attempt++ {
		err := serve(attempt)

		if isShuttingDown() {
			if logSystem {
				log.Printf("[LISTEN] %s listener on %s stopped (shutdown).", proto, addr)
			}
			return
		}
		if err == nil || errors.Is(err, http.ErrServerClosed) || errors.Is(err, net.ErrClosed) {
			if logSystem {
				log.Printf("[LISTEN] %s listener on %s closed.", proto, addr)
			}
			return
		}
		if attempt >= maxRestarts {
			log.Printf("[LISTEN] CRITICAL: %s listener on %s failed %d consecutive times and has been retired: %v. "+
				"Remaining transports continue serving. Restart sdproxy once the underlying fault is resolved.",
				proto, addr, attempt+1, err)
			return
		}

		delay := listenerBackoff(attempt + 1)
		log.Printf("[LISTEN] WARNING: %s listener on %s terminated: %v. Restarting in %s (attempt %d/%d).",
			proto, addr, err, delay, attempt+1, maxRestarts)

		select {
		case <-time.After(delay):
		case <-shutdownCh:
			return
		}
	}
}

func filterListeners(addrs []string) []string {
	if ipVersionSupport == "both" {
		return addrs
	}
	var out []string
	for _, a := range addrs {
		host, _, err := net.SplitHostPort(a)
		if err != nil {
			host = a
		}
		if addr, err := netip.ParseAddr(host); err == nil && !addrMatchesIPVersion(addr) {
			if logSystem {
				log.Printf("[LISTEN] Skipping %s: support_ip_version is '%s' only", a, ipVersionSupport)
			}
			continue
		}
		out = append(out, a)
	}
	return out
}

func startStreamDNSServer(proto, addr string, maxTCP int, rdTimeout, wrTimeout, idleTimeout time.Duration, tlsConf *tls.Config, handler dns.HandlerFunc) {
	go superviseListener(proto, addr, func(attempt int) error {
		l, err := listenLimitedTCP(proto, addr, attempt, maxTCP)
		if err != nil {
			return err
		}
		if tlsConf != nil {
			dotTLS := tlsConf.Clone()
			dotTLS.NextProtos = []string{"dot"}
			l = &tlsHandshakeListener{
				Listener:    l,
				tlsConfig:   dotTLS,
				timeout:     rdTimeout,
				idleTimeout: idleTimeout,
			}
		}

		server := &dns.Server{
			Listener:     l,
			Handler:      handler,
			ReadTimeout:  rdTimeout,
			WriteTimeout: wrTimeout,
			IdleTimeout:  func() time.Duration { return idleTimeout },
		}
		if logSystem {
			log.Printf("[LISTEN] %s on %s (Max Conns: %d)", proto, addr, maxTCP)
		}
		defer closeOnShutdown(func() { _ = server.Shutdown() })()
		return server.ActivateAndServe()
	})
}

func serveWellKnownECH(altSvc, contentType string, body []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		h := w.Header()
		h.Set("Alt-Svc", altSvc)
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
		if len(body) == 0 {
			http.Error(w, "Not Found", http.StatusNotFound)
			return
		}
		h.Set("Content-Type", contentType)
		h.Set("Cache-Control", "public, max-age=86400")
		_, _ = w.Write(body)
	}
}

func StartServers(tlsConf *tls.Config) {
	maxTCP := cfg.Server.MaxTCPConnections
	if maxTCP <= 0 {
		maxTCP = 250
	}

	initDoQStreamBudget(maxTCP)

	tcpReadTimeout := 5 * time.Second
	tcpWriteTimeout := 30 * time.Second
	if cfg.Server.UpstreamTimeoutMs > 0 {
		tcpWriteTimeout = time.Duration(cfg.Server.UpstreamTimeoutMs)*time.Millisecond + 2*time.Second
	}
	tcpIdleTimeout := 15 * time.Second

	// 1. Classic UDP
	startUDPServers(filterListeners(cfg.Server.ListenUDP), cfg.Server.UDPWorkers)

	// 2. DNS over TCP
	for _, addr := range filterListeners(cfg.Server.ListenTCP) {
		startStreamDNSServer("TCP", addr, maxTCP, tcpReadTimeout, tcpWriteTimeout, tcpIdleTimeout, nil, handleTCP)
	}

	// 3. DNS over TLS (DoT)
	for _, addr := range filterListeners(cfg.Server.ListenDoT) {
		startStreamDNSServer("DoT", addr, maxTCP, tcpReadTimeout, tcpWriteTimeout, tcpIdleTimeout, tlsConf, handleDoT)
	}

	// 4. DNS over HTTPS (DoH/HTTP1.1 + HTTP/2) + DNS over HTTP/3 (DoH3/QUIC)
	filteredWebUIHTTPS := filterListeners(cfg.WebUI.ListenHTTPS)
	var originSVCBPayload []byte
	if len(ddrECHConfig) > 0 {
		originSVCBPayload = []byte(fmt.Sprintf(`{"endpoints":[{"ech":"%s"}]}`, base64.StdEncoding.EncodeToString(ddrECHConfig)))
	}

	for _, addr := range filterListeners(cfg.Server.ListenDoH) {
		addr := addr
		muxWebUI := cfg.WebUI.Enabled && cfg.WebUI.Password != "" && slices.ContainsFunc(filteredWebUIHTTPS, func(uiAddr string) bool {
			return sameListenAddr(uiAddr, addr)
		})

		mux := http.NewServeMux()
		altSvc := buildAltSvc(addr)

		mux.HandleFunc("/dns-query", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Alt-Svc", altSvc)
			handleDoH(w, r)
		})
		mux.HandleFunc("/.well-known/origin-svcb", serveWellKnownECH(altSvc, "application/json", originSVCBPayload))
		mux.HandleFunc("/.well-known/ech", serveWellKnownECH(altSvc, "application/echconfig-list", ddrECHConfig))

		mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Alt-Svc", altSvc)
			if strings.Contains(r.Header.Get("Accept"), dohMediaType) ||
				strings.Contains(r.Header.Get("Content-Type"), dohMediaType) ||
				r.URL.Query().Get("dns") != "" {
				handleDoH(w, r)
				return
			}
			if muxWebUI && WebUIMux != nil {
				WebUIMux.ServeHTTP(w, r)
			} else {
				http.Error(w, "Not Found", http.StatusNotFound)
			}
		})

		dohTLS := tlsConf.Clone()
		dohTLS.NextProtos = []string{"h2", "http/1.1"}

		go superviseListener("DoH", addr, func(attempt int) error {
			l, err := listenLimitedTCP("DoH", addr, attempt, maxTCP)
			if err != nil {
				return err
			}
			tlsL := &tlsHandshakeListener{
				Listener:    l,
				tlsConfig:   dohTLS,
				timeout:     tcpReadTimeout,
				idleTimeout: tcpIdleTimeout,
			}

			h2Server := &http.Server{
				Handler:           mux,
				ReadTimeout:       tcpReadTimeout,
				ReadHeaderTimeout: 3 * time.Second,
				WriteTimeout:      tcpWriteTimeout,
				IdleTimeout:       tcpIdleTimeout,
				MaxHeaderBytes:    8192,
				ConnContext: func(ctx context.Context, c net.Conn) context.Context {
					return context.WithValue(ctx, http.LocalAddrContextKey, c.LocalAddr())
				},
				ErrorLog: log.New(io.Discard, "", 0),
			}

			if logSystem {
				log.Printf("[LISTEN] DoH (HTTP/1.1 + HTTP/2) on %s (Max Conns: %d)", addr, maxTCP)
				if len(ddrECHConfig) > 0 {
					log.Printf("[LISTEN] Registered /.well-known/origin-svcb & /.well-known/ech L7 discovery endpoints natively on %s", addr)
				}
			}

			defer closeOnShutdown(func() { _ = h2Server.Close() })()
			return h2Server.Serve(tlsL)
		})

		doh3TLS := tlsConf.Clone()
		doh3TLS.NextProtos = []string{"h3"}

		go superviseListener("DoH3", addr, func(_ int) error {
			h3Server := &http3.Server{
				Addr:      addr,
				Handler:   mux,
				TLSConfig: doh3TLS,
				ConnContext: func(ctx context.Context, c *quic.Conn) context.Context {
					return context.WithValue(ctx, http.LocalAddrContextKey, c.LocalAddr())
				},
				QUICConfig: &quic.Config{
					Allow0RTT:          true,
					MaxIdleTimeout:     tcpIdleTimeout,
					KeepAlivePeriod:    15 * time.Second,
					MaxIncomingStreams: 256,
				},
			}
			if logSystem {
				log.Printf("[LISTEN] DoH3 (QUIC) on %s", addr)
			}
			defer closeOnShutdown(func() { _ = h3Server.Close() })()
			return h3Server.ListenAndServe()
		})
	}

	// 5. DNS over QUIC (DoQ) — RFC 9250
	for _, addr := range filterListeners(cfg.Server.ListenDoQ) {
		addr := addr
		var activeDoQConns atomic.Int32
		go superviseListener("DoQ", addr, func(attempt int) error {
			doqTLS := tlsConf.Clone()
			doqTLS.NextProtos = []string{"doq"}
			listener, err := quic.ListenAddr(addr, doqTLS, &quic.Config{
				Allow0RTT:          true,
				MaxIdleTimeout:     tcpIdleTimeout,
				KeepAlivePeriod:    15 * time.Second,
				MaxIncomingStreams: maxDoQStreamsPerConn,
			})
			if err != nil {
				if attempt == 0 {
					log.Fatalf("[FATAL] DoQ failed on %s: %v", addr, err)
				}
				return fmt.Errorf("rebind: %w", err)
			}
			if logSystem {
				log.Printf("[LISTEN] DoQ on %s (Max Conns: %d, Streams: %d/conn, %d global)",
					addr, maxTCP, maxDoQStreamsPerConn, cap(doqStreamSem))
			}

			defer closeOnShutdown(func() { _ = listener.Close() })()
			defer listener.Close()

			consecutiveAcceptErrs := 0
			for {
				conn, err := listener.Accept(context.Background())
				if err != nil {
					if isShuttingDown() {
						return nil
					}
					if logSystem {
						log.Printf("[DOQ] Accept error on %s: %v", addr, err)
					}
					if consecutiveAcceptErrs++; consecutiveAcceptErrs >= 20 {
						return fmt.Errorf("accept failed %d consecutive times: %w", consecutiveAcceptErrs, err)
					}
					time.Sleep(250 * time.Millisecond)
					continue
				}
				consecutiveAcceptErrs = 0

				if activeDoQConns.Add(1) > int32(maxTCP) {
					activeDoQConns.Add(-1)
					_ = conn.CloseWithError(0x0, "server busy")
					if logSystem {
						log.Printf("[SECURITY] DoQ connection rejected on %s: Max Connections (%d) reached", addr, maxTCP)
					}
					continue
				}

				go func(c *quic.Conn) {
					defer activeDoQConns.Add(-1)
					handleDoQConnection(c)
				}(conn)
			}
		})
	}
}
