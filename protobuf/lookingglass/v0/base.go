package v0

import (
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/dynamicpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// textString renders a message in the text format used by String().
func textString(m proto.Message) string {
	b, err := prototext.Marshal(m)
	if err != nil {
		return ""
	}
	return string(b)
}

// dyn backs every concrete message wrapper. It remembers the descriptor
// name and lazily allocates the underlying [dynamicpb.Message], so a
// zero-value wrapper produced by a bare composite literal (e.g.
// &pb.PingRequest{}) works just like the generated struct would.
type dyn struct {
	typeName string
	dm       *dynamicpb.Message
	// dirty distinguishes the two source-of-truth modes:
	//
	//   - true  (fresh/constructed messages): exported Go fields win and the
	//     next ProtoReflect flushes them into the dynamic message. This is
	//     the mode of struct-literal construction and any later setter.
	//   - false (messages populated by unmarshalling): the dynamic message
	//     already holds the decoded data, so ProtoReflect must not overwrite
	//     it with zero Go fields until a Go-side mutation marks it dirty.
	dirty bool
}

func newDyn(name string) dyn {
	// A freshly allocated message is Go-field-driven until something
	// decodes into it.
	return dyn{typeName: name, dirty: true}
}

// markDirty records that a Go field changed and the dynamic message needs
// re-syncing on the next ProtoReflect.
func (d *dyn) markDirty() { d.dirty = true }

// flushIfDirty runs fn to sync Go fields onto the dynamic message only in
// Go-field-driven mode. The internal setters re-mark the message dirty
// while fn runs, so the flag is cleared afterwards to reflect that the
// dynamic message now matches the Go fields.
func (d *dyn) flushIfDirty(fn func()) {
	if d.dirty {
		fn()
		d.dirty = false
	}
}

// ensure lazily creates the dynamic message on first use.
func (d *dyn) ensure() *dynamicpb.Message {
	if d.dm == nil {
		md, ok := messageDescs[d.typeName]
		if !ok {
			panic("unknown message type: " + d.typeName)
		}
		d.dm = dynamicpb.NewMessage(md)
	}
	return d.dm
}

// adopt installs an already-built dynamic message (used when loading a
// decoded inbound message) and records its descriptor name. The decoded
// message becomes the source of truth until a Go setter runs.
func (d *dyn) adopt(m *dynamicpb.Message) {
	d.typeName = string(m.Descriptor().Name())
	d.dm = m
	d.dirty = false
}

// bind records the descriptor name for a zero-value wrapper created by a
// bare composite literal. Such a wrapper was Go-field-constructed, so it
// starts in the dirty (Go-driven) mode unless it has already been adopted
// by a decode.
func (d *dyn) bind(name string) {
	if d.typeName == "" {
		d.typeName = name
		if d.dm == nil {
			d.dirty = true
		}
	}
}

func (d *dyn) fd(name protoreflect.Name) protoreflect.FieldDescriptor {
	f := d.ensure().Descriptor().Fields().ByName(name)
	if f == nil {
		panic("unknown field: " + string(name))
	}
	return f
}

// raw returns the underlying dynamic message after the wrapper has flushed
// its Go fields.
func (d *dyn) raw() *dynamicpb.Message { return d.ensure() }

// scalar setters operate directly on the dynamic message.
func (d *dyn) setString(name protoreflect.Name, v string) {
	d.markDirty()
	d.ensure().Set(d.fd(name), protoreflect.ValueOfString(v))
}
func (d *dyn) setBool(name protoreflect.Name, v bool) {
	d.markDirty()
	d.ensure().Set(d.fd(name), protoreflect.ValueOfBool(v))
}
func (d *dyn) setInt64(name protoreflect.Name, v int64) {
	d.markDirty()
	d.ensure().Set(d.fd(name), protoreflect.ValueOfInt64(v))
}
func (d *dyn) setInt32(name protoreflect.Name, v int32) {
	d.markDirty()
	d.ensure().Set(d.fd(name), protoreflect.ValueOfInt32(v))
}
func (d *dyn) setUint64(name protoreflect.Name, v uint64) {
	d.markDirty()
	d.ensure().Set(d.fd(name), protoreflect.ValueOfUint64(v))
}
func (d *dyn) setFloat32(name protoreflect.Name, v float32) {
	d.markDirty()
	d.ensure().Set(d.fd(name), protoreflect.ValueOfFloat32(v))
}
func (d *dyn) setEnum(name protoreflect.Name, v protoreflect.EnumNumber) {
	d.markDirty()
	d.ensure().Set(d.fd(name), protoreflect.ValueOfEnum(v))
}

func (d *dyn) setMsg(name protoreflect.Name, v proto.Message) {
	if v == nil {
		return
	}
	d.markDirty()
	d.ensure().Set(d.fd(name), protoreflect.ValueOfMessage(v.ProtoReflect()))
}

// scalar readers.
func (d *dyn) getString(name protoreflect.Name) string { return d.ensure().Get(d.fd(name)).String() }
func (d *dyn) getBool(name protoreflect.Name) bool     { return d.ensure().Get(d.fd(name)).Bool() }
func (d *dyn) getInt64(name protoreflect.Name) int64   { return d.ensure().Get(d.fd(name)).Int() }
func (d *dyn) getInt32(name protoreflect.Name) int32   { return int32(d.ensure().Get(d.fd(name)).Int()) }
func (d *dyn) getUint64(name protoreflect.Name) uint64 { return d.ensure().Get(d.fd(name)).Uint() }
func (d *dyn) getFloat32(name protoreflect.Name) float32 {
	return float32(d.ensure().Get(d.fd(name)).Float())
}
func (d *dyn) getEnum(name protoreflect.Name) protoreflect.EnumNumber {
	return d.ensure().Get(d.fd(name)).Enum()
}
func (d *dyn) has(name protoreflect.Name) bool { return d.ensure().Has(d.fd(name)) }

// list returns the mutable list for a repeated field.
func (d *dyn) list(name protoreflect.Name) protoreflect.List {
	return d.ensure().Mutable(d.fd(name)).List()
}

// clearList empties a repeated field so a flush() that rebuilds the list
// never duplicates entries when marshalling the same struct twice.
func (d *dyn) clearList(name protoreflect.Name) {
	d.markDirty()
	d.ensure().Clear(d.fd(name))
}

func (d *dyn) appendString(name protoreflect.Name, v string) {
	d.markDirty()
	d.list(name).Append(protoreflect.ValueOfString(v))
}
func (d *dyn) appendUint32(name protoreflect.Name, v uint32) {
	d.markDirty()
	d.list(name).Append(protoreflect.ValueOfUint32(v))
}
func (d *dyn) appendMsg(name protoreflect.Name, v proto.Message) {
	d.markDirty()
	d.list(name).Append(protoreflect.ValueOfMessage(v.ProtoReflect()))
}

func (d *dyn) repeatedStrings(name protoreflect.Name) []string {
	l := d.list(name)
	out := make([]string, 0, l.Len())
	for i := 0; i < l.Len(); i++ {
		out = append(out, l.Get(i).String())
	}
	return out
}

func (d *dyn) repeatedUint32(name protoreflect.Name) []uint32 {
	l := d.list(name)
	out := make([]uint32, 0, l.Len())
	for i := 0; i < l.Len(); i++ {
		out = append(out, uint32(l.Get(i).Uint()))
	}
	return out
}

// loadTimestamp reads a nested google.protobuf.Timestamp into a concrete
// well-known value, returning nil when the field is absent.
func (d *dyn) loadTimestamp(name protoreflect.Name) *timestamppb.Timestamp {
	if !d.has(name) {
		return nil
	}
	src := d.ensure().Get(d.fd(name)).Message()
	secondsFd := src.Descriptor().Fields().ByName("seconds")
	nanosFd := src.Descriptor().Fields().ByName("nanos")
	return &timestamppb.Timestamp{
		Seconds: src.Get(secondsFd).Int(),
		Nanos:   int32(src.Get(nanosFd).Int()),
	}
}

// loadNested returns a dyn sharing the nested message backing field name,
// or false when the field is absent.
func (d *dyn) loadNested(name protoreflect.Name) (dyn, bool) {
	if !d.has(name) {
		return dyn{}, false
	}
	child := dyn{}
	child.adopt(d.ensure().Get(d.fd(name)).Message().(*dynamicpb.Message))
	return child, true
}

// loadListMessages yields the dynamic message behind each element of a
// repeated message field for wrapping and loading.
func (d *dyn) loadListMessages(name protoreflect.Name) []*dynamicpb.Message {
	l := d.list(name)
	out := make([]*dynamicpb.Message, 0, l.Len())
	for i := 0; i < l.Len(); i++ {
		out = append(out, l.Get(i).Message().(*dynamicpb.Message))
	}
	return out
}

// wrapDynamic builds a dyn over an existing dynamic message so a Load can
// populate a wrapper without copying the underlying bytes.
func wrapDynamic(m protoreflect.Message) dyn {
	dm, ok := m.(*dynamicpb.Message)
	if !ok {
		// Defensive: re-create a dynamic message and copy state.
		dm = dynamicpb.NewMessage(m.Descriptor())
		proto.Merge(dm, m.Interface())
	}
	d := dyn{}
	d.adopt(dm)
	return d
}

var _ protoreflect.Message = (*dynamicpb.Message)(nil)
