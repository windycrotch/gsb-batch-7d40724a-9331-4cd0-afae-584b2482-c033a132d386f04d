package v0

import (
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// PingRequest starts a ping against one router.
type PingRequest struct {
	dyn
	RouterId int64
	Target   string
}

func NewPingRequest() *PingRequest { return &PingRequest{dyn: newDyn("PingRequest")} }
func (m *PingRequest) flush() {
	m.bind("PingRequest")
	m.setInt64("router_id", m.RouterId)
	m.setString("target", m.Target)
}
func (m *PingRequest) ProtoReflect() protoreflect.Message {
	m.bind("PingRequest")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *PingRequest) Reset()             { *m = *NewPingRequest() }
func (m *PingRequest) String() string     { return textString(m) }
func (m *PingRequest) GetRouterId() int64 { return m.RouterId }
func (m *PingRequest) GetTarget() string  { return m.Target }
func (m *PingRequest) Load() {
	m.bind("PingRequest")
	m.RouterId = m.getInt64("router_id")
	m.Target = m.getString("target")
}

// PingStats is the parsed ping summary.
type PingStats struct {
	dyn
	Target          string
	Source          string
	PacketsSent     uint32
	PacketsReceived uint32
	LossPct         float32
	RttMinMs        float32
	RttAvgMs        float32
	RttMaxMs        float32
	RttMdevMs       float32
}

func NewPingStats() *PingStats { return &PingStats{dyn: newDyn("PingStats")} }
func (m *PingStats) flush() {
	m.bind("PingStats")
	m.setString("target", m.Target)
	m.setString("source", m.Source)
	m.setUint64("packets_sent", uint64(m.PacketsSent))
	m.setUint64("packets_received", uint64(m.PacketsReceived))
	m.setFloat32("loss_pct", m.LossPct)
	m.setFloat32("rtt_min_ms", m.RttMinMs)
	m.setFloat32("rtt_avg_ms", m.RttAvgMs)
	m.setFloat32("rtt_max_ms", m.RttMaxMs)
	m.setFloat32("rtt_mdev_ms", m.RttMdevMs)
}
func (m *PingStats) ProtoReflect() protoreflect.Message {
	m.bind("PingStats")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *PingStats) Reset()         { *m = *NewPingStats() }
func (m *PingStats) String() string { return textString(m) }

func (m *PingStats) GetTarget() string          { return m.Target }
func (m *PingStats) GetSource() string          { return m.Source }
func (m *PingStats) GetPacketsSent() uint32     { return m.PacketsSent }
func (m *PingStats) GetPacketsReceived() uint32 { return m.PacketsReceived }
func (m *PingStats) GetLossPct() float32        { return m.LossPct }
func (m *PingStats) GetRttMinMs() float32       { return m.RttMinMs }
func (m *PingStats) GetRttAvgMs() float32       { return m.RttAvgMs }
func (m *PingStats) GetRttMaxMs() float32       { return m.RttMaxMs }
func (m *PingStats) GetRttMdevMs() float32      { return m.RttMdevMs }

func (m *PingStats) Load() {
	m.bind("PingStats")
	m.Target = m.getString("target")
	m.Source = m.getString("source")
	m.PacketsSent = uint32(m.getUint64("packets_sent"))
	m.PacketsReceived = uint32(m.getUint64("packets_received"))
	m.LossPct = m.getFloat32("loss_pct")
	m.RttMinMs = m.getFloat32("rtt_min_ms")
	m.RttAvgMs = m.getFloat32("rtt_avg_ms")
	m.RttMaxMs = m.getFloat32("rtt_max_ms")
	m.RttMdevMs = m.getFloat32("rtt_mdev_ms")
}

// PingResponse carries raw output plus the parsed stats.
type PingResponse struct {
	dyn
	Result      []byte
	Timestamp   *timestamppb.Timestamp
	Parsed      *PingStats
	ParserKind  ParserKind
	ParseStatus ParseStatus
}

func NewPingResponse() *PingResponse { return &PingResponse{dyn: newDyn("PingResponse")} }
func (m *PingResponse) flush() {
	m.bind("PingResponse")
	m.setString("result", string(m.Result))
	m.setMsg("timestamp", m.Timestamp)
	if m.Parsed != nil {
		m.Parsed.flush()
		m.setMsg("parsed", m.Parsed)
	}
	m.setEnum("parser_kind", protoreflect.EnumNumber(m.ParserKind))
	m.setEnum("parse_status", protoreflect.EnumNumber(m.ParseStatus))
}
func (m *PingResponse) ProtoReflect() protoreflect.Message {
	m.bind("PingResponse")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *PingResponse) Reset()         { *m = *NewPingResponse() }
func (m *PingResponse) String() string { return textString(m) }

func (m *PingResponse) GetResult() []byte                    { return m.Result }
func (m *PingResponse) GetTimestamp() *timestamppb.Timestamp { return m.Timestamp }
func (m *PingResponse) GetParsed() *PingStats                { return m.Parsed }
func (m *PingResponse) GetParserKind() ParserKind            { return m.ParserKind }
func (m *PingResponse) GetParseStatus() ParseStatus          { return m.ParseStatus }

func (m *PingResponse) Load() {
	m.bind("PingResponse")
	m.Result = []byte(m.getString("result"))
	m.Timestamp = m.loadTimestamp("timestamp")
	m.ParserKind = ParserKind(m.getEnum("parser_kind"))
	m.ParseStatus = ParseStatus(m.getEnum("parse_status"))
	if nd, ok := m.loadNested("parsed"); ok {
		p := &PingStats{dyn: nd}
		p.Load()
		m.Parsed = p
	} else {
		m.Parsed = nil
	}
}

// TracerouteRequest starts a traceroute.
type TracerouteRequest struct {
	dyn
	RouterId int64
	Target   string
}

func NewTracerouteRequest() *TracerouteRequest {
	return &TracerouteRequest{dyn: newDyn("TracerouteRequest")}
}
func (m *TracerouteRequest) flush() {
	m.bind("TracerouteRequest")
	m.setInt64("router_id", m.RouterId)
	m.setString("target", m.Target)
}
func (m *TracerouteRequest) ProtoReflect() protoreflect.Message {
	m.bind("TracerouteRequest")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *TracerouteRequest) Reset()             { *m = *NewTracerouteRequest() }
func (m *TracerouteRequest) String() string     { return textString(m) }
func (m *TracerouteRequest) GetRouterId() int64 { return m.RouterId }
func (m *TracerouteRequest) GetTarget() string  { return m.Target }
func (m *TracerouteRequest) Load() {
	m.bind("TracerouteRequest")
	m.RouterId = m.getInt64("router_id")
	m.Target = m.getString("target")
}

// TracerouteProbe is one hop measurement.
type TracerouteProbe struct {
	dyn
	Hostname string
	Ip       string
	RttMs    float32
	Asn      uint32
}

func NewTracerouteProbe() *TracerouteProbe {
	return &TracerouteProbe{dyn: newDyn("TracerouteProbe")}
}
func (m *TracerouteProbe) flush() {
	m.bind("TracerouteProbe")
	m.setString("hostname", m.Hostname)
	m.setString("ip", m.Ip)
	m.setFloat32("rtt_ms", m.RttMs)
	m.setUint64("asn", uint64(m.Asn))
}
func (m *TracerouteProbe) ProtoReflect() protoreflect.Message {
	m.bind("TracerouteProbe")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *TracerouteProbe) Reset()              { *m = *NewTracerouteProbe() }
func (m *TracerouteProbe) String() string      { return textString(m) }
func (m *TracerouteProbe) GetHostname() string { return m.Hostname }
func (m *TracerouteProbe) GetIp() string       { return m.Ip }
func (m *TracerouteProbe) GetRttMs() float32   { return m.RttMs }
func (m *TracerouteProbe) GetAsn() uint32      { return m.Asn }
func (m *TracerouteProbe) Load() {
	m.bind("TracerouteProbe")
	m.Hostname = m.getString("hostname")
	m.Ip = m.getString("ip")
	m.RttMs = m.getFloat32("rtt_ms")
	m.Asn = uint32(m.getUint64("asn"))
}

// TracerouteHop groups the probes at one TTL.
type TracerouteHop struct {
	dyn
	Ttl    uint32
	Probes []*TracerouteProbe
}

func NewTracerouteHop() *TracerouteHop {
	return &TracerouteHop{dyn: newDyn("TracerouteHop")}
}
func (m *TracerouteHop) flush() {
	m.bind("TracerouteHop")
	m.setUint64("ttl", uint64(m.Ttl))
	m.clearList("probes")
	for _, p := range m.Probes {
		p.flush()
		m.appendMsg("probes", p)
	}
}
func (m *TracerouteHop) ProtoReflect() protoreflect.Message {
	m.bind("TracerouteHop")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *TracerouteHop) Reset()                        { *m = *NewTracerouteHop() }
func (m *TracerouteHop) String() string                { return textString(m) }
func (m *TracerouteHop) GetTtl() uint32                { return m.Ttl }
func (m *TracerouteHop) GetProbes() []*TracerouteProbe { return m.Probes }
func (m *TracerouteHop) Load() {
	m.bind("TracerouteHop")
	m.Ttl = uint32(m.getUint64("ttl"))
	m.Probes = nil
	for _, dm := range m.loadListMessages("probes") {
		p := &TracerouteProbe{dyn: wrapDynamic(dm)}
		p.Load()
		m.Probes = append(m.Probes, p)
	}
}

// TracerouteParsed is the full parsed traceroute.
type TracerouteParsed struct {
	dyn
	Target string
	Source string
	Hops   []*TracerouteHop
}

func NewTracerouteParsed() *TracerouteParsed {
	return &TracerouteParsed{dyn: newDyn("TracerouteParsed")}
}
func (m *TracerouteParsed) flush() {
	m.bind("TracerouteParsed")
	m.setString("target", m.Target)
	m.setString("source", m.Source)
	m.clearList("hops")
	for _, h := range m.Hops {
		h.flush()
		m.appendMsg("hops", h)
	}
}
func (m *TracerouteParsed) ProtoReflect() protoreflect.Message {
	m.bind("TracerouteParsed")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *TracerouteParsed) Reset()                    { *m = *NewTracerouteParsed() }
func (m *TracerouteParsed) String() string            { return textString(m) }
func (m *TracerouteParsed) GetTarget() string         { return m.Target }
func (m *TracerouteParsed) GetSource() string         { return m.Source }
func (m *TracerouteParsed) GetHops() []*TracerouteHop { return m.Hops }
func (m *TracerouteParsed) Load() {
	m.bind("TracerouteParsed")
	m.Target = m.getString("target")
	m.Source = m.getString("source")
	m.Hops = nil
	for _, dm := range m.loadListMessages("hops") {
		h := &TracerouteHop{dyn: wrapDynamic(dm)}
		h.Load()
		m.Hops = append(m.Hops, h)
	}
}

// TracerouteResponse carries raw output plus the parsed trace.
type TracerouteResponse struct {
	dyn
	Result      []byte
	Timestamp   *timestamppb.Timestamp
	Parsed      *TracerouteParsed
	ParserKind  ParserKind
	ParseStatus ParseStatus
}

func NewTracerouteResponse() *TracerouteResponse {
	return &TracerouteResponse{dyn: newDyn("TracerouteResponse")}
}
func (m *TracerouteResponse) flush() {
	m.bind("TracerouteResponse")
	m.setString("result", string(m.Result))
	m.setMsg("timestamp", m.Timestamp)
	if m.Parsed != nil {
		m.Parsed.flush()
		m.setMsg("parsed", m.Parsed)
	}
	m.setEnum("parser_kind", protoreflect.EnumNumber(m.ParserKind))
	m.setEnum("parse_status", protoreflect.EnumNumber(m.ParseStatus))
}
func (m *TracerouteResponse) ProtoReflect() protoreflect.Message {
	m.bind("TracerouteResponse")
	m.flushIfDirty(m.flush)
	return m.raw()
}
func (m *TracerouteResponse) Reset()         { *m = *NewTracerouteResponse() }
func (m *TracerouteResponse) String() string { return textString(m) }

func (m *TracerouteResponse) GetResult() []byte                    { return m.Result }
func (m *TracerouteResponse) GetTimestamp() *timestamppb.Timestamp { return m.Timestamp }
func (m *TracerouteResponse) GetParsed() *TracerouteParsed         { return m.Parsed }
func (m *TracerouteResponse) GetParserKind() ParserKind            { return m.ParserKind }
func (m *TracerouteResponse) GetParseStatus() ParseStatus          { return m.ParseStatus }

func (m *TracerouteResponse) Load() {
	m.bind("TracerouteResponse")
	m.Result = []byte(m.getString("result"))
	m.Timestamp = m.loadTimestamp("timestamp")
	m.ParserKind = ParserKind(m.getEnum("parser_kind"))
	m.ParseStatus = ParseStatus(m.getEnum("parse_status"))
	if nd, ok := m.loadNested("parsed"); ok {
		p := &TracerouteParsed{dyn: nd}
		p.Load()
		m.Parsed = p
	} else {
		m.Parsed = nil
	}
}
