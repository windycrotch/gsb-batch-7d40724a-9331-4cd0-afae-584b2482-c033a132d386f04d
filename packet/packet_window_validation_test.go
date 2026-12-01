package packet

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

func TestWindowUpdateRejectsInvalidCreditBeforeBlocking(t *testing.T) {
	good, err := NewWindowUpdatePacket(7, 100, 1).Encode()
	if err != nil {
		t.Fatal(err)
	}
	type mutation struct {
		name   string
		offset int
		value  uint32
	}
	for _, m := range []mutation{
		{"zero_bytes", 22, 0},
		{"zero_packets", 26, 0},
		{"oversized_bytes", 22, FlowWindowBytes + 1},
		{"oversized_packets", 26, FlowWindowPackets + 1},
		{"max_bytes", 22, ^uint32(0)},
	} {
		data := append([]byte(nil), good...)
		binary.BigEndian.PutUint32(data[m.offset:], m.value)
		for _, reader := range []bool{false, true} {
			var got Packet
			var n uint32
			var e error
			if reader {
				got, e = DecodeFromReader(bytes.NewReader(data))
			} else {
				got, n, e = Decode(data)
			}
			if e == nil {
				t.Fatalf("%s accepted (reader=%v, n=%d)", m.name, reader, n)
			}
			var control *StreamControlError
			if !errors.As(e, &control) {
				t.Fatalf("%s lost dialogue id: %v", m.name, e)
			}
			if control.DialogueID != 7 || control.Typ != TypeWindowUpdatePacket {
				t.Fatalf("%s wrong identity: %+v", m.name, control)
			}
			if !errors.Is(e, ErrIllegalPacket) {
				t.Fatalf("%s wrong cause: %v", m.name, e)
			}
			_ = got
		}
	}
}

func TestWindowUpdateRejectsZeroAtExactBoundary(t *testing.T) {
	if _, err := NewWindowUpdatePacket(1, 0, 1).Encode(); !errors.Is(err, ErrNonPositiveCredit) {
		t.Fatalf("zero-byte encode: %v", err)
	}
	if _, err := NewWindowUpdatePacket(1, 1, 0).Encode(); !errors.Is(err, ErrNonPositiveCredit) {
		t.Fatalf("zero-packet encode: %v", err)
	}
	// A single full-window increment is legal.
	if _, err := NewWindowUpdatePacket(1, FlowWindowBytes, FlowWindowPackets).Encode(); err != nil {
		t.Fatalf("full window rejected: %v", err)
	}
}

func TestRejectedStreamPacketIsLocalOnly(t *testing.T) {
	p := NewRejectedStreamPacket(TypeWindowUpdatePacket, 99, ErrIllegalPacket)
	if p.SessionID() != 99 {
		t.Fatalf("session id: %d", p.SessionID())
	}
	if _, err := p.Encode(); !errors.Is(err, ErrIllegalPacket) {
		t.Fatalf("rejected marker encoded: %v", err)
	}
	// A nil cause must not produce an unobservable marker.
	if cause := NewRejectedStreamPacket(TypeWindowUpdatePacket, 1, nil).Cause; cause == nil {
		t.Fatal("nil cause not defaulted")
	}
}
