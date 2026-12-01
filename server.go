/*
File:    server.go
Version: 1.48.0 (Split)
Last Updated: 30-Nov-2026 14:54 CET
Description:
  DNS request handlers, bounded payload readers, and response writers for TCP,
  DoT, DoH, and DoQ. Listener initialization lives in server_init.go.

Changes:
  1.48.0 - [OPTIMIZE/CLEANUP] Compacted DoH POST error dispatch and trimmed
           redundant comments.
  1.47.0 - [OPTIMIZE/DEDUP] Extracted `readBoundedPayload`, `remoteHostAddr`,
           `logSecurityRateLimited`, and `baseDNSWriter`.
  1.46.0 - [PERF/SECURITY] Rejected undersized (< 12-byte) DoH and DoQ payloads
           prior to `dns.Msg` allocation and cached `remoteAddr` on writers.
  1.45.0 - [SECURITY/FIX] Added HTTP security headers to `dohResponseWriter`
           and rejected zero-length DoQ messages.
  1.44.0 - [SECURITY/FIX] Preserved `dns.ConnectionStater` on `tlsHandshakeConn`.
  1.43.0 - [FIX] Guarded `[SECURITY]` log lines with `if logSystem`.
  1.42.0 - [SECURITY/FIX] Restored `localAddr` propagation across DoH and DoQ.
  1.41.0 - [SECURITY/FIX] Fixed buffer handling in DoH and DoQ writers.
  1.40.0 - [SECURITY/FIX] Enforced `application/dns-message` on DoH POST.
  1.39.0 - [SECURITY/FIX] Guarded DoQ length prefix against uint16 wraparound.
*/

package main

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync/atomic"
	"time"

	"github.com/miekg/dns"
	"github.com/quic-go/quic-go"
)

const (
	maxDoQStreamsPerConn = 64
	doqSheddingErrorCode = 0
	minDNSHeaderBytes    = 12
	dohMediaType         = "application/dns-message"
)

var (
	errStreamStalled   = errors.New("stream stalled")
	errPayloadTooBig   = errors.New("payload exceeded 64KB limit")
	errPayloadTooShort = errors.New("payload shorter than minimum")
)

var (
	doqStreamSem        chan struct{}
	doqShedLastLog      atomic.Int64
	dohMediaTypeLastLog atomic.Int64
)

func initDoQStreamBudget(maxConns int) {
	doqStreamSem = make(chan struct{}, max(maxConns*4, maxDoQStreamsPerConn))
}

func acquireDoQStream(connSem chan struct{}) bool {
	select {
	case connSem <- struct{}{}:
	default:
		return false
	}
	if doqStreamSem == nil {
		return true
	}
	select {
	case doqStreamSem <- struct{}{}:
		return true
	default:
		<-connSem
		return false
	}
}

func releaseDoQStream(connSem chan struct{}) {
	if doqStreamSem != nil {
		<-doqStreamSem
	}
	<-connSem
}

func logSecurityRateLimited(last *atomic.Int64, interval time.Duration, format string, args ...any) {
	now := time.Now().UnixNano()
	prev := last.Load()
	if now-prev > int64(interval) && last.CompareAndSwap(prev, now) && logSystem {
		log.Printf(format, args...)
	}
}

func readBoundedPayload(r io.Reader, minBytes int) ([]byte, error) {
	bufPtr := largeBufPool.Get().(*[]byte)
	defer largeBufPool.Put(bufPtr)
	buf := *bufPtr

	n, zeroReads := 0, 0
	for {
		c, readErr := r.Read(buf[n:])
		n += c
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return nil, readErr
		}
		if c == 0 {
			if zeroReads++; zeroReads > 64 {
				return nil, errStreamStalled
			}
		} else {
			zeroReads = 0
		}
		if n == len(buf) {
			var dummy [1]byte
			if extra, _ := r.Read(dummy[:]); extra > 0 {
				return nil, errPayloadTooBig
			}
			break
		}
	}
	if n < minBytes {
		return nil, errPayloadTooShort
	}
	out := make([]byte, n)
	copy(out, buf[:n])
	return out, nil
}

func remoteIPFromAddr(a net.Addr) string {
	if a == nil {
		return ""
	}
	switch v := a.(type) {
	case *net.UDPAddr:
		if v.IP != nil {
			return v.IP.String()
		}
	case *net.TCPAddr:
		if v.IP != nil {
			return v.IP.String()
		}
	case *net.IPAddr:
		if v.IP != nil {
			return v.IP.String()
		}
	}
	s := a.String()
	if host, _, err := net.SplitHostPort(s); err == nil {
		return host
	}
	return s
}

func remoteHostAddr(raw string) (string, netip.Addr) {
	if raw == "" {
		return "", netip.Addr{}
	}
	host := raw
	if h, _, err := net.SplitHostPort(raw); err == nil {
		host = h
	}
	if a, err := netip.ParseAddr(host); err == nil {
		return host, a.Unmap()
	}
	return host, netip.Addr{}
}

func isDoHMediaType(v string) bool {
	media, _, _ := strings.Cut(v, ";")
	return strings.EqualFold(strings.TrimSpace(media), dohMediaType)
}

func handleTCP(w dns.ResponseWriter, r *dns.Msg) {
	ProcessDNS(w, r, remoteIPFromAddr(w.RemoteAddr()), "TCP", "", "")
}

func handleDoT(w dns.ResponseWriter, r *dns.Msg) {
	ip := remoteIPFromAddr(w.RemoteAddr())
	var sni string
	proto := "DoT"

	var state *tls.ConnectionState
	if cs, ok := w.(dns.ConnectionStater); ok {
		state = cs.ConnectionState()
	}
	if state == nil {
		if rw, ok := w.(interface{ Conn() net.Conn }); ok {
			if tc, ok := rw.Conn().(interface{ ConnectionState() tls.ConnectionState }); ok {
				st := tc.ConnectionState()
				state = &st
			}
		}
	}
	if state != nil {
		sni = state.ServerName
		if state.ECHAccepted {
			proto += "+ECH"
		}
	}
	ProcessDNS(w, r, ip, proto, sni, "")
}

func handleDoH(w http.ResponseWriter, r *http.Request) {
	host, parsedRemote := remoteHostAddr(r.RemoteAddr)
	var (
		payload []byte
		err     error
	)

	switch r.Method {
	case http.MethodPost:
		if !isDoHMediaType(r.Header.Get("Content-Type")) {
			_ = r.Body.Close()
			logSecurityRateLimited(&dohMediaTypeLastLog, 60*time.Second,
				"[SECURITY] Rejected a DoH POST from %s with Content-Type %q; RFC 8484 requires %q.",
				host, r.Header.Get("Content-Type"), dohMediaType)
			http.Error(w, "Unsupported Media Type", http.StatusUnsupportedMediaType)
			return
		}

		payload, err = readBoundedPayload(r.Body, minDNSHeaderBytes)
		_ = r.Body.Close()
		if err != nil {
			status, msg, penalize := http.StatusBadRequest, "Bad request", false
			switch {
			case errors.Is(err, errStreamStalled):
				status, msg, penalize = http.StatusRequestTimeout, "Request body stalled", true
			case errors.Is(err, errPayloadTooBig):
				status, msg, penalize = http.StatusRequestEntityTooLarge, "Payload Too Large", true
			case errors.Is(err, errPayloadTooShort):
				msg, penalize = "Malformed DNS payload", true
			}
			if penalize {
				PenalizeClient(host, parsedRemote, -1)
			}
			http.Error(w, msg, status)
			return
		}

	case http.MethodGet:
		b64 := r.URL.Query().Get("dns")
		if b64 == "" {
			http.Error(w, "Missing dns parameter", http.StatusBadRequest)
			return
		}
		if len(b64) > 87500 {
			PenalizeClient(host, parsedRemote, -1)
			http.Error(w, "Payload Too Large", http.StatusRequestEntityTooLarge)
			return
		}
		payload, err = base64.RawURLEncoding.DecodeString(strings.TrimRight(b64, "="))
		if err != nil || len(payload) < minDNSHeaderBytes {
			http.Error(w, "Invalid base64 payload", http.StatusBadRequest)
			return
		}

	default:
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	msg := new(dns.Msg)
	if err := msg.Unpack(payload); err != nil {
		PenalizeClient(host, parsedRemote, -1)
		http.Error(w, "Malformed DNS payload", http.StatusBadRequest)
		return
	}

	var localAddr net.Addr
	if la, ok := r.Context().Value(http.LocalAddrContextKey).(net.Addr); ok {
		localAddr = la
	}
	var remoteAddr net.Addr
	if parsedRemote.IsValid() {
		remoteAddr = &net.IPAddr{IP: parsedRemote.AsSlice()}
	}

	proto := "DoH"
	if r.ProtoMajor == 3 || strings.HasPrefix(r.Proto, "HTTP/3") {
		proto = "DoH3"
	}
	var sni string
	if r.TLS != nil {
		sni = r.TLS.ServerName
		if r.TLS.ECHAccepted {
			proto += "+ECH"
		}
	}

	ProcessDNS(&dohResponseWriter{
		baseDNSWriter: baseDNSWriter{remoteAddr: remoteAddr, localAddr: localAddr},
		w:             w,
	}, msg, host, proto, sni, r.URL.Path)
}

func handleDoQConnection(conn *quic.Conn) {
	remoteAddr := conn.RemoteAddr()
	host, parsedRemote := remoteHostAddr(remoteIPFromAddr(remoteAddr))
	localAddr := conn.LocalAddr()

	cs := conn.ConnectionState()
	sni := cs.TLS.ServerName
	proto := "DoQ"
	if cs.TLS.ECHAccepted {
		proto += "+ECH"
	}

	connStreamSem := make(chan struct{}, maxDoQStreamsPerConn)

	for {
		stream, err := conn.AcceptStream(context.Background())
		if err != nil {
			return
		}

		if !acquireDoQStream(connStreamSem) {
			stream.CancelRead(doqSheddingErrorCode)
			stream.CancelWrite(doqSheddingErrorCode)
			logSecurityRateLimited(&doqShedLastLog, 60*time.Second,
				"[SECURITY] DoQ stream shed from %s: stream capacity reached (per-connection limit %d, global limit %d).",
				host, maxDoQStreamsPerConn, cap(doqStreamSem))
			continue
		}

		go func(s *quic.Stream) {
			defer releaseDoQStream(connStreamSem)
			defer func() {
				if r := recover(); r != nil {
					log.Printf("[PANIC] Recovered in DoQ stream handler: %v", r)
				}
			}()
			defer s.Close()

			_ = s.SetReadDeadline(time.Now().Add(5 * time.Second))

			var lenBuf [2]byte
			if _, err := io.ReadFull(s, lenBuf[:]); err != nil {
				return
			}
			length := binary.BigEndian.Uint16(lenBuf[:])
			if length < minDNSHeaderBytes {
				if length > 0 {
					PenalizeClient(host, parsedRemote, -1)
				}
				return
			}

			payload := make([]byte, length)
			if _, err := io.ReadFull(s, payload); err != nil {
				return
			}
			msg := new(dns.Msg)
			if err := msg.Unpack(payload); err != nil {
				PenalizeClient(host, parsedRemote, -1)
				return
			}
			ProcessDNS(&doqResponseWriter{
				baseDNSWriter: baseDNSWriter{remoteAddr: remoteAddr, localAddr: localAddr},
				stream:        s,
				remoteIP:      host,
			}, msg, host, proto, sni, "")
		}(stream)
	}
}

func buildAltSvc(addr string) string {
	_, port, err := net.SplitHostPort(addr)
	if err != nil || port == "" {
		port = "443"
	}
	return `h3=":` + port + `"; ma=86400`
}

type baseDNSWriter struct {
	remoteAddr net.Addr
	localAddr  net.Addr
}

func (b *baseDNSWriter) LocalAddr() net.Addr  { return b.localAddr }
func (b *baseDNSWriter) RemoteAddr() net.Addr { return b.remoteAddr }
func (b *baseDNSWriter) TsigStatus() error    { return nil }
func (b *baseDNSWriter) TsigTimersOnly(bool)  {}
func (b *baseDNSWriter) Hijack()              {}

type dohResponseWriter struct {
	baseDNSWriter
	w http.ResponseWriter
}

func (dw *dohResponseWriter) WriteMsg(msg *dns.Msg) error {
	bufPtr := largeBufPool.Get().(*[]byte)
	defer largeBufPool.Put(bufPtr)

	packed, err := msg.PackBuffer((*bufPtr)[:0])
	if err != nil {
		return err
	}
	hdr := dw.w.Header()
	hdr.Set("Content-Type", dohMediaType)
	hdr.Set("X-Content-Type-Options", "nosniff")
	hdr.Set("Cache-Control", "no-store")
	hdr.Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
	_, err = dw.w.Write(packed)
	return err
}

func (dw *dohResponseWriter) Write(b []byte) (int, error) { return dw.w.Write(b) }
func (dw *dohResponseWriter) Close() error                { return nil }

type doqResponseWriter struct {
	baseDNSWriter
	stream   *quic.Stream
	remoteIP string
}

func (dw *doqResponseWriter) WriteMsg(msg *dns.Msg) error {
	bufPtr := largeBufPool.Get().(*[]byte)
	defer largeBufPool.Put(bufPtr)

	packed, err := msg.PackBuffer((*bufPtr)[:0])
	if err != nil {
		return err
	}

	if len(packed) > 65535 {
		oversize := len(packed)
		truncated := new(dns.Msg)
		truncated.SetReply(msg)
		truncated.Truncated = true

		packed, err = truncated.PackBuffer((*bufPtr)[:0])
		if err != nil {
			return err
		}
		if logSystem {
			log.Printf("[SECURITY] DoQ response to %s exceeded the RFC 9250 length prefix (%d bytes); replaced with an empty TC=1 answer so the client retries.",
				dw.remoteIP, oversize)
		}
	}

	var lenBuf [2]byte
	binary.BigEndian.PutUint16(lenBuf[:], uint16(len(packed)))

	_ = dw.stream.SetWriteDeadline(time.Now().Add(5 * time.Second))
	if _, err = dw.stream.Write(lenBuf[:]); err != nil {
		return err
	}
	_, err = dw.stream.Write(packed)
	return err
}

func (dw *doqResponseWriter) Write(b []byte) (int, error) { return dw.stream.Write(b) }
func (dw *doqResponseWriter) Close() error                { return dw.stream.Close() }
