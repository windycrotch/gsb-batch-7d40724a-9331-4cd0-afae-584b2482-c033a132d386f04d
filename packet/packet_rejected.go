package packet

import (
	"fmt"
	"io"
)

// StreamControlError reports a control packet whose fixed-size payload has
// already been consumed from the wire, but whose contents were rejected. The
// retained dialogue ID lets the connection reader route the rejection to the
// named stream instead of failing the entire transport. Because the payload
// has been read in full, the connection remains in sync and unrelated
// dialogues keep working.
type StreamControlError struct {
	DialogueID uint64
	Typ        Type
	Err        error
}

func (e *StreamControlError) Error() string {
	return fmt.Sprintf("%s rejected for dialogue %d: %v",
		e.Typ.String(), e.DialogueID, e.Err)
}

func (e *StreamControlError) Unwrap() error { return e.Err }

// ErrNonPositiveCredit is reported when a WindowUpdate carries a zero byte or
// packet credit. Credits are increments, so both must be present.
var ErrNonPositiveCredit = fmt.Errorf("window update credit must be positive: %w", ErrIllegalPacket)

// RejectedStreamPacket is a local-only marker: a control packet arrived from
// the wire but failed validation. It is never encoded. The multiplexer routes
// it to the named dialogue and terminates only that stream, keeping the
// connection and every unrelated dialogue alive and observable.
type RejectedStreamPacket struct {
	*PacketHeader
	DialogueID uint64
	Cause      error
}

func NewRejectedStreamPacket(typ Type, dialogueID uint64, cause error) *RejectedStreamPacket {
	if cause == nil {
		cause = ErrIllegalPacket
	}
	return &RejectedStreamPacket{
		PacketHeader: &PacketHeader{Version: V01, Typ: typ, PacketLen: 0},
		DialogueID:   dialogueID,
		Cause:        cause,
	}
}

func (p *RejectedStreamPacket) SessionID() uint64      { return p.DialogueID }
func (p *RejectedStreamPacket) SetSessionID(id uint64) { p.DialogueID = id }

func (p *RejectedStreamPacket) Encode() ([]byte, error)          { return nil, ErrIllegalPacket }
func (p *RejectedStreamPacket) Decode([]byte) (uint32, error)    { return 0, ErrIllegalPacket }
func (p *RejectedStreamPacket) DecodeFromReader(io.Reader) error { return ErrIllegalPacket }
