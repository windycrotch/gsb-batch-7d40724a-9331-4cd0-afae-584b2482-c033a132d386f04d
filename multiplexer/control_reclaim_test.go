package multiplexer

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/singchia/geminio"
	"github.com/singchia/geminio/conn"
	"github.com/singchia/geminio/packet"
)

// openEstablished opens a dialogue from a client manager against a matching
// server manager (with AcceptDialogue enabled) and returns the client-side
// dialogue.
func openEstablished(t *testing.T, cm, sm *dialogueMgr) *dialogue {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	opened := make(chan Dialogue, 1)
	openErr := make(chan error, 1)
	go func() {
		d, e := cm.OpenDialogueContext(ctx, nil, "")
		if e != nil {
			openErr <- e
			return
		}
		opened <- d
	}()
	accepted := make(chan error, 1)
	go func() {
		_, e := sm.AcceptDialogue()
		accepted <- e
	}()
	var cd *dialogue
	select {
	case d := <-opened:
		cd = d.(*dialogue)
	case e := <-openErr:
		t.Fatal(e)
	case <-time.After(3 * time.Second):
		t.Fatal("open stalled")
	}
	select {
	case e := <-accepted:
		if e != nil {
			t.Fatal(e)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("accept stalled")
	}
	return cd
}

// TestResetReclaimsPendingOpeningOnOpener covers the NegotiateID contract from
// the opener's perspective: the peer's reset quotes the opening ID we
// advertised. The pending entry must be reclaimed and the open must return,
// never lingering in negotiatingDialogues or pendingByPeerNegotiate.
func TestResetReclaimsPendingOpeningOnOpener(t *testing.T) {
	c, s := contextTestPair(t)
	mux, err := NewDialogueMgr(c)
	if err != nil {
		t.Fatal(err)
	}
	dm := mux.(*dialogueMgr)
	t.Cleanup(func() { close(dm.closeCh) })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, e := dm.OpenDialogueContext(ctx, nil, "")
		result <- e
	}()
	req := nextSession(t, s)
	peerID := req.NegotiateID()
	dm.mtx.RLock()
	pending := dm.negotiatingDialogues[peerID]
	dm.mtx.RUnlock()
	if pending == nil {
		t.Fatal("pending opening not registered")
	}

	// A reset quoting exactly that ID arrives before any SessionAck.
	dm.applyReset(&packet.StreamResetPacket{DialogueID: 0, NegotiateID: peerID})

	select {
	case e := <-result:
		if e == nil {
			t.Fatal("open succeeded despite reset")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("reset did not release the pending open")
	}
	awaitContextSignal(t, pending.Done())
	dm.mtx.RLock()
	left := len(dm.negotiatingDialogues)
	_, stillIndexed := dm.pendingByPeerNegotiate[peerID]
	dm.mtx.RUnlock()
	if left != 0 || stillIndexed {
		t.Fatalf("pending entry lingered: negotiating=%d peerIndexed=%v", left, stillIndexed)
	}
}

// TestResetReclaimsPendingOpeningOnRecipient covers the accepting side, where
// the pending entry is keyed under a locally generated ID but the peer quoted
// its own opening ID.
func TestResetReclaimsPendingOpeningOnRecipient(t *testing.T) {
	c, s := contextTestPair(t)
	cmux, err := NewDialogueMgr(c)
	if err != nil {
		t.Fatal(err)
	}
	smux, err := NewDialogueMgr(s)
	if err != nil {
		t.Fatal(err)
	}
	cm, sm := cmux.(*dialogueMgr), smux.(*dialogueMgr)
	t.Cleanup(func() { close(cm.closeCh); close(sm.closeCh) })

	// A synthetic recipient-side opening: keyed locally, with a peer-visible ID
	// recorded exactly as the SessionPacket handler would.
	dg, err := NewDialogue(sm.cn, sm.multiplexerOpts.opts,
		OptionDialogueNegotiatingID(999, false),
		OptionDialogueDelegate(sm),
		OptionDialogueLogger(sm.log),
		OptionDialoguePacketFactory(sm.pf))
	if err != nil {
		t.Fatal(err)
	}
	const peerID uint64 = 424242
	sm.registerPending(dg, peerID)
	sm.mtx.RLock()
	if len(sm.negotiatingDialogues) != 1 || sm.pendingByPeerNegotiate[peerID] != dg {
		sm.mtx.RUnlock()
		t.Fatal("recipient pending not parked")
	}
	sm.mtx.RUnlock()

	sm.applyReset(&packet.StreamResetPacket{DialogueID: 0, NegotiateID: peerID})
	awaitContextSignal(t, dg.Done())
	sm.mtx.RLock()
	leftN := len(sm.negotiatingDialogues)
	leftPeer := len(sm.pendingByPeerNegotiate)
	sm.mtx.RUnlock()
	if leftN != 0 || leftPeer != 0 {
		t.Fatalf("recipient pending lingered: negotiating=%d peerIndexed=%d", leftN, leftPeer)
	}

	// The opener may also quote the pending ID in DialogueID with no
	// NegotiateID. That form must resolve the same entry.
	dg2, err := NewDialogue(sm.cn, sm.multiplexerOpts.opts,
		OptionDialogueNegotiatingID(777, false),
		OptionDialogueDelegate(sm),
		OptionDialogueLogger(sm.log),
		OptionDialoguePacketFactory(sm.pf))
	if err != nil {
		t.Fatal(err)
	}
	const peerID2 uint64 = 515151
	sm.registerPending(dg2, peerID2)
	sm.applyReset(&packet.StreamResetPacket{DialogueID: peerID2})
	awaitContextSignal(t, dg2.Done())
	sm.mtx.RLock()
	leftN = len(sm.negotiatingDialogues)
	leftPeer = len(sm.pendingByPeerNegotiate)
	sm.mtx.RUnlock()
	if leftN != 0 || leftPeer != 0 {
		t.Fatalf("DialogueID-only reset lingered pending: negotiating=%d peerIndexed=%d", leftN, leftPeer)
	}
}

// TestWindowUpdateCannotReviveResetStream proves in-flight credit for a
// terminated dialogue neither resurrects it nor accrues to the closed stream.
func TestWindowUpdateCannotReviveResetStream(t *testing.T) {
	c, s := contextTestPair(t)
	cmux, err := NewDialogueMgr(c)
	if err != nil {
		t.Fatal(err)
	}
	smux, err := NewDialogueMgr(s, OptionMultiplexerAcceptDialogue())
	if err != nil {
		t.Fatal(err)
	}
	cm, sm := cmux.(*dialogueMgr), smux.(*dialogueMgr)
	t.Cleanup(func() { close(cm.closeCh); close(sm.closeCh) })

	real := openEstablished(t, cm, sm)
	if real.flow == nil {
		t.Fatal("no flow state")
	}
	real.flow.mu.Lock()
	before := real.flow.sendBytes
	real.flow.mu.Unlock()

	cm.applyReset(&packet.StreamResetPacket{DialogueID: real.dialogueID})
	select {
	case <-real.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("reset did not terminate the dialogue")
	}

	// A late update naming the closed dialogue must be ignored, not applied.
	cm.applyCredit(&packet.WindowUpdatePacket{DialogueID: real.dialogueID, Credit: 4096, Packets: 1})
	real.flow.mu.Lock()
	after := real.flow.sendBytes
	real.flow.mu.Unlock()
	if after != before {
		t.Fatalf("credit revived a reset stream: before=%d after=%d", before, after)
	}
	if !real.Aborted() {
		t.Fatal("reset stream lost its aborted state")
	}
}

// TestMalformedControlRejectsStreamOnly asserts that a locally rejected control
// packet terminates just the named stream and keeps the transport alive.
func TestMalformedControlRejectsStreamOnly(t *testing.T) {
	c, s := contextTestPair(t)
	closed := make(chan struct{}, 1)
	wrapped := &noKillConn{Conn: c, closed: closed}
	cmux, err := NewDialogueMgr(wrapped)
	if err != nil {
		t.Fatal(err)
	}
	smux, err := NewDialogueMgr(s, OptionMultiplexerAcceptDialogue())
	if err != nil {
		t.Fatal(err)
	}
	dm, sm := cmux.(*dialogueMgr), smux.(*dialogueMgr)
	t.Cleanup(func() { close(dm.closeCh); close(sm.closeCh) })

	real := openEstablished(t, dm, sm)

	// Simulate the connection reader's decode-stage rejection for a malformed
	// window update on this dialogue.
	dm.applyReject(packet.NewRejectedStreamPacket(packet.TypeWindowUpdatePacket, real.dialogueID, packet.ErrNonPositiveCredit))

	select {
	case <-real.Done():
	case <-time.After(2 * time.Second):
		t.Fatal("malformed control did not terminate the stream")
	}
	if got := real.Rejected(); !errors.Is(got, packet.ErrNonPositiveCredit) {
		t.Fatalf("rejection cause lost: %v", got)
	}
	if dm.RejectedControls() == 0 {
		t.Fatal("rejection not observable")
	}
	select {
	case <-closed:
		t.Fatal("malformed control killed the transport")
	default:
	}
}

// noKillConn records ForceClose calls without actually tearing down the pair,
// so the test can assert the stream-only rejection path never closes it.
type noKillConn struct {
	conn.Conn
	closed chan struct{}
}

func (c *noKillConn) ForceClose() {
	select {
	case c.closed <- struct{}{}:
	default:
	}
}

var _ = geminio.ErrStreamAborted
