package packet

import (
	"encoding/binary"
	"io"
)

// V1 uses both byte and packet credits. Packet credits bound queue occupancy,
// including zero-length writes. The byte window admits every legal V01 packet.
const (
	FlowControlV1     uint32 = 1
	FlowWindowBytes   uint32 = 16 * 1024 * 1024
	FlowWindowPackets uint32 = 64
)

// WindowUpdatePacket returns consumed receive capacity; it never consumes credit.
// Credit is incremental, on the ordered reliable connection, not an absolute limit.
type WindowUpdatePacket struct {
	*PacketHeader
	DialogueID uint64
	Credit     uint32
	Packets    uint32
}

func NewWindowUpdatePacket(sessionID uint64, credit, packets uint32) *WindowUpdatePacket {
	return &WindowUpdatePacket{PacketHeader: &PacketHeader{Version: V01, Typ: TypeWindowUpdatePacket, PacketLen: 16}, DialogueID: sessionID, Credit: credit, Packets: packets}
}
func (p *WindowUpdatePacket) SessionID() uint64      { return p.DialogueID }
func (p *WindowUpdatePacket) SetSessionID(id uint64) { p.DialogueID = id }
func (p *WindowUpdatePacket) Encode() ([]byte, error) {
	if err := p.validateEncode(); err != nil {
		return nil, err
	}
	hdr, err := p.PacketHeader.Encode()
	if err != nil {
		return nil, err
	}
	data := make([]byte, 16)
	binary.BigEndian.PutUint64(data, p.DialogueID)
	binary.BigEndian.PutUint32(data[8:], p.Credit)
	binary.BigEndian.PutUint32(data[12:], p.Packets)
	binary.BigEndian.PutUint32(hdr[10:], 16)
	return append(hdr, data...), nil
}

// validateEncode only rejects the zero-credit form. The upper-bound check is a
// decode-stage concern: locally accumulated returns are already bounded by the
// per-dialogue window, and failing Encode would tear down the whole transport
// for what can only be an internal bookkeeping bug.
func (p *WindowUpdatePacket) validateEncode() error {
	if p.Credit == 0 || p.Packets == 0 {
		return ErrNonPositiveCredit
	}
	return nil
}

// validateDecode enforces the incremental-credit invariant. Both credits must
// be positive, and neither may declare more than one full window: a legal peer
// only ever returns capacity it previously consumed, so a larger increment can
// never be honoured. Zero credit is especially dangerous because it would
// silently withhold capacity and stall the peer's writer forever.
func (p *WindowUpdatePacket) validateDecode() error {
	if p.Credit == 0 || p.Packets == 0 {
		return ErrNonPositiveCredit
	}
	if p.Credit > FlowWindowBytes || p.Packets > FlowWindowPackets {
		return ErrIllegalPacket
	}
	return nil
}

func (p *WindowUpdatePacket) reject(err error) error {
	return &StreamControlError{DialogueID: p.DialogueID, Typ: p.Typ, Err: err}
}

func (p *WindowUpdatePacket) Decode(data []byte) (uint32, error) {
	if p.PacketLen != 16 {
		return 0, ErrIllegalPacket
	}
	if len(data) < 16 {
		return 0, ErrIncompletePacket
	}
	p.DialogueID = binary.BigEndian.Uint64(data)
	p.Credit = binary.BigEndian.Uint32(data[8:])
	p.Packets = binary.BigEndian.Uint32(data[12:])
	if err := p.validateDecode(); err != nil {
		return 0, p.reject(err)
	}
	return 16, nil
}
func (p *WindowUpdatePacket) DecodeFromReader(r io.Reader) error {
	if p.PacketLen != 16 {
		return ErrIllegalPacket
	}
	var data [16]byte
	if _, err := io.ReadFull(r, data[:]); err != nil {
		return err
	}
	_, err := p.Decode(data[:])
	return err
}
