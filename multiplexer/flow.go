package multiplexer

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/singchia/geminio"
	"github.com/singchia/geminio/packet"
)

// All dialogue traffic except the initial handshake is budgeted, including
// MessageAck/Response payloads and graceful close packets. Window updates bypass
// dialogue queues. No reordering of the existing dialogue state machine occurs.
func flowControlled(p packet.Packet) bool {
	switch p.Type() {
	case packet.TypeStreamResetPacket, packet.TypeSessionPacket, packet.TypeSessionAckPacket, packet.TypeWindowUpdatePacket:
		return false
	}
	return true
}
func outgoingCost(p packet.Packet) (uint32, error) {
	if raw, ok := p.(*packet.StreamPacket); ok {
		if len(raw.Data)+8 > packet.MaxDecodablePacketLen {
			return 0, packet.ErrPacketTooLarge
		}
		return uint32(len(raw.Data) + 22), nil
	}
	encoded, err := p.Encode()
	if err != nil {
		return 0, err
	}
	if len(encoded)-14 > packet.MaxDecodablePacketLen {
		return 0, packet.ErrPacketTooLarge
	}
	return uint32(len(encoded)), nil
}
func incomingCost(p packet.Packet) uint32 {
	return uint32(p.(interface{ WireLength() int }).WireLength())
}

type dialogueFlow struct {
	mu                             sync.Mutex
	sendBytes, sendPackets         uint32
	recvBytes, recvPackets         uint32
	returnedBytes, returnedPackets uint32
	wake                           chan struct{}
}

func newDialogueFlow() *dialogueFlow {
	return &dialogueFlow{sendBytes: packet.FlowWindowBytes, recvBytes: packet.FlowWindowBytes, sendPackets: packet.FlowWindowPackets, recvPackets: packet.FlowWindowPackets, wake: make(chan struct{}, 1)}
}
func (f *dialogueFlow) acquire(ctx context.Context, n uint32) error {
	if n > packet.FlowWindowBytes {
		return packet.ErrPacketTooLarge
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		f.mu.Lock()
		if f.sendBytes >= n && f.sendPackets > 0 {
			f.sendBytes -= n
			f.sendPackets--
			f.mu.Unlock()
			return nil
		}
		f.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-f.wake:
		}
	}
}
func (f *dialogueFlow) update(n, count uint32) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	// Subtraction avoids uint32 overflow on hostile updates.
	if n == 0 || count == 0 || n > packet.FlowWindowBytes-f.sendBytes || count > packet.FlowWindowPackets-f.sendPackets {
		return false
	}
	f.sendBytes += n
	f.sendPackets += count
	select {
	case f.wake <- struct{}{}:
	default:
	}
	return true
}
func (f *dialogueFlow) reserveReceive(n uint32) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if n > f.recvBytes || f.recvPackets == 0 {
		return false
	}
	f.recvBytes -= n
	f.recvPackets--
	return true
}

// Batch credit returns without a timer. The byte threshold stays BELOW
// window - maximum legal packet, so withholding a partial batch cannot strand
// a sender waiting to send a large packet. Likewise the packet threshold is
// smaller than the packet window. Idle flows need no trailing update.
func (f *dialogueFlow) releaseReceive(n uint32) (uint32, uint32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.recvBytes += n
	f.recvPackets++
	f.returnedBytes += n
	f.returnedPackets++
	if f.returnedBytes < packet.FlowWindowBytes/4 && f.returnedPackets < packet.FlowWindowPackets/2 {
		return 0, 0
	}
	credit, count := f.returnedBytes, f.returnedPackets
	f.returnedBytes, f.returnedPackets = 0, 0
	return credit, count
}

func (dm *dialogueMgr) deliver(dg *dialogue, ch chan packet.Packet, p packet.Packet) {
	if dg.flow == nil { // Legacy peers retain the existing wire behavior.
		select {
		case ch <- p:
		case <-dg.ctx.Done():
		case <-dm.flowCtx.Done():
		}
		return
	}
	if dg.ctx.Err() != nil {
		return
	}
	if flowControlled(p) && !dg.flow.reserveReceive(incomingCost(p)) {
		dm.cn.ForceClose() // Peer exceeded negotiated capacity: protocol violation.
		return
	}
	// Credit guarantees room: credited packets plus two handshake slots. Never let one dialogue block the shared dispatcher.
	select {
	case ch <- p:
	case <-dg.ctx.Done():
	default:
		dm.cn.ForceClose()
	}
}

// lookupDialogue resolves a control packet's dialogue ID to its target under a
// single lock acquisition. A dialogue moves from the pending maps to the
// established map during open; looking them up separately lets that transition
// slip between checks, silently dropping the control packet. Pending entries
// are consulted by local key and by the ID the peer quoted, so the lookup
// works from either role before publication completes.
func (dm *dialogueMgr) lookupDialogue(dialogueID, negotiateID uint64) *dialogue {
	dm.mtx.RLock()
	defer dm.mtx.RUnlock()
	if dg := dm.dialogues[dialogueID]; dg != nil {
		return dg
	}
	if dg := dm.negotiatingDialogues[dialogueID]; dg != nil {
		return dg
	}
	if dg := dm.pendingByPeerNegotiate[dialogueID]; dg != nil {
		return dg
	}
	if negotiateID != 0 && negotiateID != dialogueID {
		if dg := dm.negotiatingDialogues[negotiateID]; dg != nil {
			return dg
		}
		if dg := dm.pendingByPeerNegotiate[negotiateID]; dg != nil {
			return dg
		}
	}
	return nil
}

// registerPending indexes an in-flight opening under every ID the peer might
// quote in a reset: our local key, the local NegotiatingID, and the peer's
// NegotiateID once it is known.
func (dm *dialogueMgr) registerPending(dg *dialogue, peerNegotiateID uint64) {
	dm.mtx.Lock()
	defer dm.mtx.Unlock()
	dm.negotiatingDialogues[dg.negotiatingID] = dg
	if dg.negotiatingID != 0 {
		dm.pendingByPeerNegotiate[dg.negotiatingID] = dg
	}
	if peerNegotiateID != 0 {
		dg.peerNegotiatingID = peerNegotiateID
		dm.pendingByPeerNegotiate[peerNegotiateID] = dg
	}
}

func (dm *dialogueMgr) applyCredit(p *packet.WindowUpdatePacket) {
	if !dm.flowCapable() {
		// A window update on a connection that never negotiated flow control
		// is a protocol violation by an unsupported peer. The decoder already
		// validated the payload, so this is not a per-stream fault.
		dm.cn.ForceClose()
		return
	}
	dg := dm.lookupDialogue(p.DialogueID, 0)
	// Late updates for a dialogue that has already terminated are harmless;
	// IDs are never reused, so the credit must not revive or accrue anywhere.
	if dg == nil || dg.ctx.Err() != nil {
		return
	}
	if dg.flow == nil || !dg.flow.update(p.Credit, p.Packets) {
		// An update that cannot fit the remaining window would have been
		// caught here; decode already rejected non-positive and oversized
		// declarations, so this only fires on internal desynchronisation.
		// Terminate the owning stream, not the shared transport.
		dg.receiveReject(packet.NewRejectedStreamPacket(packet.TypeWindowUpdatePacket, p.DialogueID, packet.ErrIllegalPacket))
	}
}

// applyReject handles a locally synthesized rejection for a control packet
// whose payload failed validation. Only the named stream is terminated: decoding
// consumed the full fixed-size body, so the transport stays in sync and other
// streams remain usable. The rejection is observable through the closed
// stream's subsequent I/O returning ErrStreamAborted instead of hanging.
func (dm *dialogueMgr) applyReject(p *packet.RejectedStreamPacket) {
	dm.rejectedControlsAdd()
	if p.DialogueID == 0 {
		return
	}
	dm.log.Warnf("rejected %s for dialogue %d: %v",
		p.Type().String(), p.DialogueID, p.Cause)
	dg := dm.lookupDialogue(p.DialogueID, p.DialogueID)
	if dg == nil {
		return
	}
	dm.receiveReject(dg, p)
}

// RejectedControls reports how many inbound control packets were refused.
// It is safe to call concurrently with packet dispatch.
func (dm *dialogueMgr) RejectedControls() uint64 {
	return atomic.LoadUint64(&dm.rejectedControls)
}

func (dm *dialogueMgr) rejectedControlsAdd() {
	atomic.AddUint64(&dm.rejectedControls, 1)
}

func (dm *dialogueMgr) flowCapable() bool {
	c, ok := dm.cn.(interface{ FlowControl() uint32 })
	return ok && c.FlowControl() == packet.FlowControlV1
}

// receiveReject terminates the dialogue and reclaims its pending negotiation
// entry, mirroring receiveReset. A malformed update for a stream that is still
// negotiating must not leave that opening alive.
func (dm *dialogueMgr) receiveReject(dg *dialogue, p *packet.RejectedStreamPacket) {
	dm.reclaimPending(dg)
	dg.receiveReject(p)
}
func (dm *dialogueMgr) returnCredit(dg *dialogue, id uint64, n, count uint32) {
	dm.creditMu.Lock()
	if dm.flowCtx.Err() != nil {
		dm.creditMu.Unlock()
		return
	}
	p := dm.credits[dg]
	if p == nil {
		p = packet.NewWindowUpdatePacket(id, 0, 0)
		dm.credits[dg] = p
	}
	p.Credit += n
	p.Packets += count
	dm.creditMu.Unlock()
	select {
	case dm.creditWake <- struct{}{}:
	default:
	}
}

// One writer per connection coalesces returns without blocking the dispatcher or
// any dialogue FSM. A dialogue has at most one pending entry, bounded by its
// outstanding credit; ForceClose/connection teardown interrupt blocked writes.
func (dm *dialogueMgr) writeCredits() {
	defer close(dm.creditDone)
	defer func() {
		if r := recover(); r != nil {
			dm.log.Errorf("window writer panic: %v", r)
			dm.cn.ForceClose()
		}
	}()
	for {
		select {
		case <-dm.flowCtx.Done():
			return
		case <-dm.creditWake:
		}
		dm.creditMu.Lock()
		resets := dm.resets
		dm.resets = make(map[uint64]*packet.StreamResetPacket)
		batch := dm.credits
		dm.credits = make(map[*dialogue]*packet.WindowUpdatePacket)
		dm.creditMu.Unlock()
		for _, p := range resets {
			if !dm.writeControl(p) {
				return
			}
			dm.resetWritten()
		}
		for dg, p := range batch {
			if dg.ctx.Err() != nil {
				continue
			}
			if !dm.writeControl(p) {
				return
			}
		}
	}
}

// Both queues bypass per-dialogue data and credit. A stalled transport cannot
// retain control notifications forever; closing it releases all peer dialogues.
func (dm *dialogueMgr) writeControl(p packet.Packet) bool {
	ctx, cancel := context.WithTimeout(dm.flowCtx, 30*time.Second)
	defer cancel()
	var err error
	if reset, ok := p.(*packet.StreamResetPacket); ok {
		if writer, ok := dm.cn.(interface {
			WriteResetContext(context.Context, *packet.StreamResetPacket) error
		}); ok {
			err = writer.WriteResetContext(ctx, reset)
		} else {
			err = dm.cn.WriteContext(ctx, p)
		}
	} else {
		err = dm.cn.WriteContext(ctx, p)
	}
	if err != nil {
		dm.cn.ForceClose()
		return false
	}
	return true
}
func (dm *dialogueMgr) resetCapable() bool {
	c, ok := dm.cn.(interface{ StreamReset() uint32 })
	return ok && c.StreamReset() == packet.StreamResetV1
}

func (dm *dialogueMgr) queueReset(dg *dialogue) error {
	if !dm.resetCapable() {
		return geminio.ErrStreamAbortUnsupported
	}
	// Established ID when we have one; otherwise quote the peer's NegotiateID
	// so a reset racing an in-flight open can still reclaim the peer's pending
	// entry. OpenStreamContext owns negotiation cancellation for our own open.
	dm.mtx.RLock()
	var id uint64
	negotiateID := dg.peerNegotiatingID
	for key, current := range dm.dialogues {
		if current == dg {
			id = key
			break
		}
	}
	if id == 0 {
		id = dg.negotiatingID
	}
	dm.mtx.RUnlock()
	if id == 0 {
		return nil
	}
	dm.creditMu.Lock()
	if dm.flowCtx.Err() != nil {
		dm.creditMu.Unlock()
		return nil
	}
	// Existing dialogues must always be able to publish their terminal notice.
	// A burst is bounded by already admitted dialogues, not an arbitrary queue
	// cap. Pause new handshakes instead of killing unrelated active streams.
	if _, exists := dm.resets[id]; !exists {
		dm.resetPending++
	}
	if dm.resetPending >= resetHighWater && dm.resetPressure == nil {
		dm.resetPressure = make(chan struct{})
	}
	dm.resets[id] = packet.NewStreamResetPacket(id)
	dm.resets[id].NegotiateID = negotiateID
	delete(dm.credits, dg)
	dm.creditMu.Unlock()
	select {
	case dm.creditWake <- struct{}{}:
	default:
	}
	return nil
}

// applyReset handles a peer's stream reset. A reset is legal only when both
// sides independently negotiated stream_reset. An unsupported peer's reset is
// rejected for the named stream, never by tearing down the whole connection:
// the connection and unrelated dialogues keep working.
func (dm *dialogueMgr) applyReset(p *packet.StreamResetPacket) {
	if !dm.resetCapable() {
		dm.log.Errorf("reset rejected, stream_reset not negotiated, dialogueID: %d, negotiateID: %d, clientID: %d",
			p.DialogueID, p.NegotiateID, dm.cn.ClientID())
		dm.rejectReset(p)
		return
	}
	dg := dm.lookupDialogue(p.DialogueID, p.NegotiateID)
	if dg == nil {
		// A reset naming a pending opening we cannot find is still observable,
		// not silently dropped. When a NegotiateID is present it should always
		// resolve; report it and count it, then give up on that stream only.
		dm.rejectedControlsAdd()
		if p.NegotiateID != 0 {
			dm.log.Errorf("reset for unknown negotiateID: %d, dialogueID: %d, clientID: %d",
				p.NegotiateID, p.DialogueID, dm.cn.ClientID())
		}
		return
	}
	// The receiver must reclaim the pending opening entry now; otherwise an
	// entry would linger after the opener abandoned the handshake.
	dm.receiveReset(dg)
}

// rejectReset is the observable rejection path for an unnegotiated reset. It
// terminates the named stream, if any, and never affects the connection.
func (dm *dialogueMgr) rejectReset(p *packet.StreamResetPacket) {
	dg := dm.lookupDialogue(p.DialogueID, p.NegotiateID)
	if dg == nil {
		dm.rejectedControlsAdd()
		return
	}
	target := p.DialogueID
	if target == 0 {
		target = dg.negotiatingID
	}
	dm.receiveReject(dg, packet.NewRejectedStreamPacket(packet.TypeStreamResetPacket, target, geminio.ErrStreamAbortUnsupported))
}

// receiveReset terminates the dialogue and reclaims every pending-negotiation
// index entry under the manager lock, so a later SessionAck cannot resurrect
// an abandoned opening.
func (dm *dialogueMgr) receiveReset(dg *dialogue) {
	dm.reclaimPending(dg)
	dg.receiveReset()
}

// reclaimPending forgets an in-flight dialogue from all pending indexes.
func (dm *dialogueMgr) reclaimPending(dg *dialogue) {
	dm.mtx.Lock()
	defer dm.mtx.Unlock()
	if dg.negotiatingID != 0 && dm.negotiatingDialogues[dg.negotiatingID] == dg {
		delete(dm.negotiatingDialogues, dg.negotiatingID)
	}
	if dg.negotiatingID != 0 && dm.pendingByPeerNegotiate[dg.negotiatingID] == dg {
		delete(dm.pendingByPeerNegotiate, dg.negotiatingID)
	}
	if peer := dg.peerNegotiatingID; peer != 0 && dm.pendingByPeerNegotiate[peer] == dg {
		delete(dm.pendingByPeerNegotiate, peer)
	}
}

// Hysteresis avoids waking every opener for every single completed reset.
const resetHighWater = 256
const resetLowWater = resetHighWater / 2

// waitResetDrain is only used by new-stream callers/handshake goroutines, never
// the shared packet dispatcher or Abort. Count in-flight writes as well as the
// pending map: moving a batch out of the map has not drained the transport.
func (dm *dialogueMgr) waitResetDrain(ctx context.Context) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if dm.flowCtx.Err() != nil {
			return ErrOperationOnClosedMultiplexer
		}
		dm.creditMu.Lock()
		pressure := dm.resetPressure
		dm.creditMu.Unlock()
		if pressure == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-dm.flowCtx.Done():
			return ErrOperationOnClosedMultiplexer
		case <-pressure:
		}
	}
}

func (dm *dialogueMgr) resetWritten() {
	dm.creditMu.Lock()
	defer dm.creditMu.Unlock()
	dm.resetPending--
	if dm.resetPending <= resetLowWater && dm.resetPressure != nil {
		close(dm.resetPressure)
		dm.resetPressure = nil
	}
}
