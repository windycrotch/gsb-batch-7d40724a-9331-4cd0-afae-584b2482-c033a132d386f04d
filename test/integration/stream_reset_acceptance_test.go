package integration

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/singchia/geminio"
	"github.com/singchia/geminio/client"
	"github.com/singchia/geminio/packet"
	"github.com/singchia/geminio/server"
	"github.com/singchia/geminio/test/harness"
)

// listenEndPair builds a real server.Listen + client.NewEnd pair.
func listenEndPair(t *testing.T, so *server.EndOptions, co *client.EndOptions) (geminio.End, geminio.End) {
	t.Helper()
	ln, err := server.Listen("tcp", "127.0.0.1:0", so)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })

	type result struct {
		end geminio.End
		err error
	}
	accepted := make(chan result, 1)
	go func() {
		s, e := ln.AcceptEnd()
		accepted <- result{s, e}
	}()
	c, err := client.NewEnd("tcp", ln.Addr().String(), co)
	if err != nil {
		t.Fatal(err)
	}
	r := <-accepted
	if r.err != nil {
		t.Fatal(r.err)
	}
	t.Cleanup(func() { c.Close(); r.end.Close() })
	return r.end, c
}

func openStreamPair(t *testing.T, s, c geminio.End) (geminio.Stream, geminio.Stream) {
	t.Helper()
	type result struct {
		stream geminio.Stream
		err    error
	}
	accepted := make(chan result, 1)
	go func() {
		ss, e := s.AcceptStream()
		accepted <- result{ss, e}
	}()
	cs, err := c.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	r := <-accepted
	if r.err != nil {
		t.Fatal(r.err)
	}
	return r.stream, cs
}

func fillWriteWindow(t *testing.T, s geminio.Stream) {
	t.Helper()
	block := make([]byte, 32*1024)
	var written int64
	s.SetWriteDeadline(time.Now().Add(200 * time.Millisecond))
	defer s.SetWriteDeadline(time.Time{})
	for {
		n, err := s.Write(block)
		written += int64(n)
		if err != nil {
			if !errors.Is(err, os.ErrDeadlineExceeded) {
				t.Fatalf("fill window: %v", err)
			}
			return
		}
		if written > int64(packet.FlowWindowBytes)+2*32*1024 {
			t.Fatal("send window never bounded the writer")
		}
	}
}

// TestResetInterleavedWithWindowUpdatesRealEndpoints is the headline acceptance
// test: a reset and window updates interleave on one stream; the reset stream's
// write returns an error instead of hanging, while a sibling stream keeps
// working on the same connection.
func TestResetInterleavedWithWindowUpdatesRealEndpoints(t *testing.T) {
	harness.LogSilence(t)
	so := server.NewEndOptions()
	co := client.NewEndOptions()
	so.SetBufferSize(2, 2)
	co.SetBufferSize(2, 2)
	s, c := listenEndPair(t, so, co)

	// The reset stream's receiver never reads, so the sender's window fills and
	// any further write blocks.
	peer, resetter := openStreamPair(t, s, c)
	fillWriteWindow(t, resetter)

	// Interleave: while the writer is blocked, abort the peer side. Its reset
	// must terminate the blocked writer.
	if err := geminio.AbortStream(peer); err != nil {
		t.Fatalf("abort: %v", err)
	}
	block := make([]byte, 1024)
	deadlineCh := make(chan error, 1)
	go func() {
		// Deliberately no write deadline: the reset alone must unblock the
		// writer, not a caller-imposed timer.
		_, e := resetter.Write(block)
		deadlineCh <- e
	}()
	select {
	case e := <-deadlineCh:
		if !errors.Is(e, geminio.ErrStreamAborted) {
			t.Fatalf("write on reset stream: %v", e)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("write on reset stream hung")
	}

	// A sibling stream on the SAME connection still transfers both directions.
	sibling, siblingPeer := openStreamPair(t, s, c)
	sibling.SetDeadline(time.Now().Add(2 * time.Second))
	siblingPeer.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := sibling.Write([]byte("alive")); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(siblingPeer, buf); err != nil || string(buf) != "alive" {
		t.Fatalf("sibling transfer: %q %v", buf, err)
	}
	if _, err := siblingPeer.Write([]byte("back!")); err != nil {
		t.Fatal(err)
	}
	if _, err := io.ReadFull(sibling, buf); err != nil || string(buf) != "back!" {
		t.Fatalf("sibling reverse: %q %v", buf, err)
	}
}

// injectingConn lets a test write arbitrary packets in the client->server
// direction the way a non-conforming peer would, serialising with the client's
// own writes so the framing stays intact.
type injectingConn struct {
	net.Conn
	mu sync.Mutex
}

func (c *injectingConn) Write(b []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.Conn.Write(b)
}

func (c *injectingConn) inject(p packet.Packet) error {
	data, err := p.Encode()
	if err != nil {
		return err
	}
	return c.injectRaw(data)
}

func (c *injectingConn) injectRaw(data []byte) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, err := c.Conn.Write(data)
	return err
}

// rawWindowUpdate builds a wire-format window update that bypasses Encode's
// local validation, letting a test deliver an illegal credit the decoder must
// reject. It returns the full header+body frame.
func rawWindowUpdate(dialogueID uint64, credit, packets uint32) []byte {
	raw := make([]byte, 14+16)
	raw[0] = byte(packet.V01)
	raw[1] = byte(packet.TypeWindowUpdatePacket)
	binary.BigEndian.PutUint64(raw[2:10], 0x77)
	binary.BigEndian.PutUint32(raw[10:14], 16)
	binary.BigEndian.PutUint64(raw[14:22], dialogueID)
	binary.BigEndian.PutUint32(raw[22:26], credit)
	binary.BigEndian.PutUint32(raw[26:30], packets)
	return raw
}

// TestResetWithoutNegotiationRejectsStreamNotConnection verifies that a peer
// which never negotiated stream_reset cannot kill the connection with a reset.
// The named stream is rejected and becomes observably terminal, while the
// connection and other streams keep working.
func TestResetWithoutNegotiationRejectsStreamNotConnection(t *testing.T) {
	harness.LogSilence(t)
	rawS, rawC := harness.NewConnPair(t)

	so := server.NewEndOptions()
	so.SetStreamReset(false)
	co := client.NewEndOptions()
	co.SetStreamReset(false)

	type result struct {
		end geminio.End
		err error
	}
	serverCh := make(chan result, 1)
	go func() {
		e, e2 := server.NewEndWithConn(rawS, so)
		serverCh <- result{e, e2}
	}()
	dialerConn := &injectingConn{Conn: rawC}
	c, err := client.NewEndWithDialer(func() (net.Conn, error) { return dialerConn, nil }, co)
	if err != nil {
		t.Fatal(err)
	}
	r := <-serverCh
	if r.err != nil {
		t.Fatal(r.err)
	}
	s := r.end
	t.Cleanup(func() { c.Close(); s.Close() })

	peer, victim := openStreamPair(t, s, c)
	defer victim.ForceClose()

	// A reset naming the server-side stream, sent despite no negotiation.
	if err := dialerConn.inject(packet.NewStreamResetPacket(peer.StreamID())); err != nil {
		t.Fatal(err)
	}

	// The named stream becomes terminal with the rejection cause, not a hang.
	deadline := time.Now().Add(3 * time.Second)
	for {
		_, e := peer.Write([]byte("late"))
		if e != nil {
			if !errors.Is(e, geminio.ErrStreamAbortUnsupported) {
				t.Fatalf("rejected stream write: %v", e)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("stream not rejected after unnegotiated reset")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// The connection is NOT closed: a fresh stream negotiates and transfers.
	next, nextPeer := openStreamPair(t, s, c)
	next.SetDeadline(time.Now().Add(2 * time.Second))
	nextPeer.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := next.Write([]byte("conn alive")); err != nil {
		t.Fatalf("connection killed by rejected reset: %v", err)
	}
	buf := make([]byte, 10)
	if _, err := io.ReadFull(nextPeer, buf); err != nil || string(buf) != "conn alive" {
		t.Fatalf("post-rejection transfer: %q %v", buf, err)
	}
}

// TestMalformedWindowUpdateTerminatesStreamBeforeBlocking proves zero/oversized
// credit fails at decode and terminates only the named stream. The writer must
// observe a terminal error instead of blocking on a window that will never be
// replenished, and the connection must keep serving siblings.
func TestMalformedWindowUpdateTerminatesStreamBeforeBlocking(t *testing.T) {
	harness.LogSilence(t)
	rawS, rawC := harness.NewConnPair(t)
	so := server.NewEndOptions()
	co := client.NewEndOptions()
	so.SetBufferSize(1, 1)
	co.SetBufferSize(1, 1)
	type result struct {
		end geminio.End
		err error
	}
	serverCh := make(chan result, 1)
	go func() {
		e, e2 := server.NewEndWithConn(rawS, so)
		serverCh <- result{e, e2}
	}()
	dialerConn := &injectingConn{Conn: rawC}
	c, err := client.NewEndWithDialer(func() (net.Conn, error) { return dialerConn, nil }, co)
	if err != nil {
		t.Fatal(err)
	}
	r := <-serverCh
	if r.err != nil {
		t.Fatal(r.err)
	}
	s := r.end
	t.Cleanup(func() { c.Close(); s.Close() })

	peer, victim := openStreamPair(t, s, c)
	defer victim.ForceClose()

	// Zero byte credit is illegal: credit is an increment, so it can never
	// replenish capacity. Deliver it raw to bypass Encode's local check.
	for _, illegal := range []struct{ credit, packets uint32 }{
		{0, 1},                          // zero bytes
		{1, 0},                          // zero packets
		{packet.FlowWindowBytes + 1, 1}, // oversized declaration
	} {
		if err := dialerConn.injectRaw(rawWindowUpdate(peer.StreamID(), illegal.credit, illegal.packets)); err != nil {
			t.Fatal(err)
		}
	}

	// The writer must fail promptly instead of blocking on a dead window.
	deadline := time.Now().Add(3 * time.Second)
	for {
		_, e := peer.Write([]byte("x"))
		if e != nil {
			if !errors.Is(e, packet.ErrIllegalPacket) && !errors.Is(e, geminio.ErrStreamAborted) {
				t.Fatalf("malformed update terminal error: %v", e)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("malformed window update left the writer hanging")
		}
		time.Sleep(5 * time.Millisecond)
	}

	// The connection survives: a fresh stream still transfers.
	next, nextPeer := openStreamPair(t, s, c)
	next.SetDeadline(time.Now().Add(2 * time.Second))
	nextPeer.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := next.Write([]byte("alive")); err != nil {
		t.Fatalf("connection killed by malformed update: %v", err)
	}
	buf := make([]byte, 5)
	if _, err := io.ReadFull(nextPeer, buf); err != nil || string(buf) != "alive" {
		t.Fatalf("post-malformed transfer: %q %v", buf, err)
	}
}

// TestResetReclaimsPendingOpeningRealEndpoints drives the pending-opening
// reclamation through the public API: the accepting side aborts immediately
// after Accept, before the opener can confirm, and both ends must release the
// opening and leave no retained stream.
func TestResetReclaimsPendingOpeningRealEndpoints(t *testing.T) {
	harness.LogSilence(t)
	so := server.NewEndOptions()
	co := client.NewEndOptions()
	so.SetStreamReset(true)
	co.SetStreamReset(true)
	s, c := listenEndPair(t, so, co)

	for i := 0; i < 50; i++ {
		acceptAbort := make(chan error, 1)
		go func() {
			b, e := s.AcceptStream()
			if e == nil {
				e = geminio.AbortStream(b)
			}
			acceptAbort <- e
		}()
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		opener, err := geminio.OpenStreamContext(ctx, c)
		cancel()
		if errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("iter %d reset lost during opening", i)
		}
		if opener != nil {
			opener.SetReadDeadline(time.Now().Add(time.Second))
			if _, err := opener.Read(make([]byte, 1)); !errors.Is(err, geminio.ErrStreamAborted) {
				t.Fatalf("iter %d opener not aborted: %v", i, err)
			}
		} else if err == nil {
			t.Fatalf("iter %d open returned neither stream nor error", i)
		}
		if err := <-acceptAbort; err != nil {
			t.Fatalf("iter %d abort: %v", i, err)
		}
		waitStreams(t, c, 1)
		waitStreams(t, s, 1)
	}
}
